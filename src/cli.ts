#!/usr/bin/env bun
// supercomputer: a repo's jobs on Google Cloud Compute Engine VMs (primary/default) or Instabox boxes (optional).
//   supercomputer run --jobs jobs.json --out runs/x [--provider gcp|instabox] [--gcp-project P] [--zone Z] [--spot] [--iap] [--gcs-bucket B] [--max-boxes 50] [--size large] [--timing] [--strict-once]
//   supercomputer batch fetch runs/x   pick a batch up from runs/x/batch.json: fetch what finished, run the rest
//   supercomputer status               active provider, warm pool and boxes running for this client
//   supercomputer reap [--keep 15m] [--hold-keep 2h] [--until-empty]
//                                      delete paused/stopped boxes of the warm pool past their keep (and expired holds after pulling outputs)
//   supercomputer image build [NAME]   build the repo's custom GCE image (or Instabox snapshot) from supercomputer.toml
//   supercomputer doctor               check provider auth, project, APIs, SSH/IAP and GCS bucket readiness
//   supercomputer setup [...]          configure ~/.config/supercomputer/config.toml (provider, zone, spot, bucket, etc.)
//   supercomputer ssh BOX [-- CMD...]  open an SSH/IAP shell or run a streaming command on a managed box
//   supercomputer logs BOX [--job J] [--follow]
//                                      stream or print remote job logs from a managed box
//   supercomputer forward BOX PORT[:REMOTE_PORT]
//                                      forward a local port to a remote port on a managed GCE VM
//   supercomputer --skill              how to use it, for an agent

import {existsSync, readFileSync, readdirSync, rmSync, statSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {basename, dirname, join, resolve} from 'node:path'
import {parseArgs} from 'node:util'
import {type GcpConfig, parseProviderName, readUserConfig, resolveGcpConfig, resolveProvider, userConfigPath, writeUserConfig} from './config.ts'
import {readConfig, readJobs, sizeOf} from './jobs.ts'
import {fetchLedger, launch, peer} from './peer.ts'
import {makeProvider} from './providers.ts'
import {ensureReaper, reapOnce, reapUntilEmpty} from './reaper.ts'
import {batchProviderMeta, lockedSizes, newBatch, owner, readBatch, run} from './run.ts'
import {pack, root} from './tree.ts'

const log = (s: string) => console.error(`${new Date().toISOString().slice(11, 19)} ${s}`)
const USAGE = [
  'usage: supercomputer <command> [options]',
  '',
  'commands:',
  '  run --jobs FILE --out DIR [options]                 run a batch of jobs',
  '  launch --jobs FILE --ledger OWNER/REPO [options]    launch a controller-less batch',
  '  batch fetch DIR | --ledger OWNER/REPO#BATCH --out D resume/fetch an existing batch',
  '  status [--all] [provider options]                   show warm pool and running boxes',
  '  reap [--keep 15m] [--hold-keep 2h] [--until-empty]  reap expired paused/held boxes',
  '  image build [NAME] [provider options]               build custom GCE image or Instabox snapshot',
  '  doctor [provider options]                           verify provider auth, APIs, and transport',
  '  setup [options]                                     inspect or write user config',
  '  ssh BOX [-- CMD...]                                 SSH/IAP into a managed box',
  '  logs BOX [--batch ID] [--job NAME] [--follow]       view or stream job logs on a box',
  '  forward BOX LOCAL_PORT[:REMOTE_PORT]                port-forward to a GCE VM over SSH/IAP',
  '  --skill                                             print agent guide (SKILL.md)',
  '',
  'provider options:',
  '  --provider gcp|instabox      compute provider (default: gcp when configured)',
  '  --gcp-project, --project P   GCP project ID (or SUPERCOMPUTER_GCP_PROJECT / gcloud config)',
  '  --zone Z / --region R        GCE zone or region (default: us-central1-a)',
  '  --spot                       use GCE Spot VMs',
  '  --iap / --no-iap             tunnel SSH/SCP through Identity-Aware Proxy',
  '  --no-external-ip             create private GCE VMs (implies --iap)',
  '  --gcs-bucket BUCKET          optional GCS bucket for tree/artifact sync',
  '  --auto-stop DURATION         idle auto-stop timeout on GCE VMs (default: 15m)',
  '  --machine-family FAMILY      GCE machine family (default: e2; e.g. e2, n2, n2d, c3)',
  '  --disk-size GB               GCE boot disk size in GB (default: 50)',
].join('\n')

function seconds(s: string): number {
  const m = /^(\d+)(s|m|h)?$/.exec(s)
  if (!m) throw new Error(`a duration: 90s, 30m, 2h (got ${s})`)
  return Number(m[1]) * {s: 1, m: 60, h: 3600}[(m[2] ?? 's') as 's' | 'm' | 'h']
}

function count(s: string, what: string): number {
  const n = Number(s)
  if (!Number.isInteger(n) || n < 1) throw new Error(`${what}: a whole number from 1 (got ${s})`)
  return n
}

const q = (s: string) => `'${s.replaceAll("'", `'\\''`)}'`

// A local file's or folder's content as one sha256 (each file's path, mode and bytes, in order).
async function digest(p: string): Promise<string> {
  const h = new Bun.CryptoHasher('sha256')
  const walk = (d: string, rel: string) => {
    const st = statSync(d)
    if (!st.isDirectory()) return void h.update(`${rel}\0${st.mode & 0o111 ? 'x' : '-'}\0`).update(readFileSync(d))
    for (const e of readdirSync(d).sort()) walk(join(d, e), `${rel}/${e}`)
  }
  walk(p, '.')
  return h.digest('hex')
}

const loop = {
  poll: {type: 'string', default: '5s'},
  keep: {type: 'string', default: '15m'},
  'hold-keep': {type: 'string', default: '2h'},
} as const

const providerOpts = {
  provider: {type: 'string'},
  'gcp-project': {type: 'string'},
  project: {type: 'string'},
  zone: {type: 'string'},
  region: {type: 'string'},
  spot: {type: 'boolean'},
  iap: {type: 'boolean'},
  'no-iap': {type: 'boolean'},
  'no-external-ip': {type: 'boolean'},
  'gcs-bucket': {type: 'string'},
  'auto-stop': {type: 'string'},
  'machine-family': {type: 'string'},
  'disk-size': {type: 'string'},
} as const

function extractCliGcp(v: Record<string, unknown>): Partial<GcpConfig> {
  const gcp: Partial<GcpConfig> = {}
  const proj = (v['gcp-project'] ?? v.project) as string | undefined
  if (proj) gcp.project = proj
  if (typeof v.zone === 'string') gcp.zone = v.zone
  if (typeof v.region === 'string') gcp.region = v.region
  if (v.spot === true) gcp.spot = true
  if (v.iap === true) gcp.iap = true
  else if (v['no-iap'] === true) gcp.iap = false
  if (v['no-external-ip'] === true) gcp.noExternalIp = true
  if (typeof v['gcs-bucket'] === 'string') gcp.bucket = v['gcs-bucket']
  if (typeof v['auto-stop'] === 'string') gcp.autoStop = v['auto-stop']
  if (typeof v['machine-family'] === 'string') gcp.machineFamily = v['machine-family']
  if (typeof v['disk-size'] === 'string') gcp.diskSizeGb = count(v['disk-size'], '--disk-size')
  return gcp
}

async function tryRepoConfig(providerHint?: 'gcp' | 'instabox') {
  const repo = await root(process.cwd()).catch(() => undefined)
  return repo ? readConfig(repo, providerHint) : undefined
}

async function main(argv: string[]): Promise<number> {
  const [cmd, ...rest] = argv
  if (cmd === '--skill' || cmd === 'skill') {
    console.log(readFileSync(join(import.meta.dir, '..', 'SKILL.md'), 'utf8'))
    return 0
  }
  if (!cmd || cmd === '--help' || cmd === '-h' || cmd === 'help') {
    console.log(USAGE)
    return 0
  }
  if (cmd === 'doctor') {
    const {values: v} = parseArgs({args: rest, options: {...providerOpts}})
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg, requireProject: false})
    const report = await provider.doctor()
    console.log(`provider: ${provider.describe()}`)
    for (const c of report.checks) {
      console.log(`  [${c.ok ? 'ok' : 'FAIL'}] ${c.name}: ${c.detail}`)
      if (!c.ok && c.hint) console.log(`         hint: ${c.hint}`)
    }
    return report.ok ? 0 : 1
  }
  if (cmd === 'setup') {
    const {values: v} = parseArgs({
      args: rest,
      options: {
        ...providerOpts,
        'no-spot': {type: 'boolean'},
        'clear-bucket': {type: 'boolean'},
      },
    })
    const cur = readUserConfig()
    const cliGcp = extractCliGcp(v)
    const hasChanges = Boolean(
      v.provider ||
        Object.keys(cliGcp).length > 0 ||
        v['no-spot'] ||
        v['clear-bucket'],
    )
    if (!hasChanges) {
      const resolvedProv = resolveProvider({userCfg: cur})
      console.log(`config file: ${userConfigPath()}`)
      console.log(`active provider: ${resolvedProv}`)
      if (resolvedProv === 'gcp') {
        const g = resolveGcpConfig({userCfg: cur, requireProject: false})
        console.log(`  project:        ${g.project || '(not set — set SUPERCOMPUTER_GCP_PROJECT or run `gcloud config set project <PROJECT>`)'}`)
        console.log(`  zone:           ${g.zone}`)
        console.log(`  machine_family: ${g.machineFamily}`)
        console.log(`  spot:           ${g.spot}`)
        console.log(`  iap:            ${g.iap}`)
        console.log(`  auto_stop:      ${g.autoStop}`)
        console.log(`  bucket:         ${g.bucket ? `gs://${g.bucket}` : '(none — direct SSH/SCP sync)'}`)
      }
      console.log('\nTo update defaults, e.g.:')
      console.log('  supercomputer setup --provider gcp --zone us-central1-a [--spot] [--gcs-bucket my-bucket]')
      console.log('  supercomputer doctor')
      return 0
    }
    const next = {
      provider: v.provider ? parseProviderName(v.provider) : cur.provider ?? 'gcp',
      gcp: {
        ...cur.gcp,
        ...cliGcp,
        ...(v['no-spot'] ? {spot: false} : {}),
        ...(v['clear-bucket'] ? {bucket: undefined} : {}),
      },
    }
    const path = writeUserConfig(next)
    console.log(`saved ${path}`)
    return 0
  }
  if (cmd === 'run') {
    const {values: v} = parseArgs({
      args: rest,
      options: {
        jobs: {type: 'string'},
        out: {type: 'string'},
        'max-boxes': {type: 'string', default: '50'},
        'max-attempts': {type: 'string', default: '3'},
        size: {type: 'string'},
        timing: {type: 'boolean', default: false},
        'strict-once': {type: 'boolean', default: false},
        env: {type: 'string', multiple: true, default: []},
        ...loop,
        ...providerOpts,
      },
    })
    if (!v.jobs || !v.out) throw new Error('run needs --jobs FILE and --out DIR')
    const out = resolve(v.out)
    const repo = await root(process.cwd())
    const jobs = readJobs(resolve(v.jobs))
    const cliGcp = extractCliGcp(v)
    let batch = readBatch(out)
    const initialCfg = readConfig(repo)
    const providerName = resolveProvider({
      cliProvider: v.provider,
      cliGcp,
      batchProvider: batch?.provider,
      repoProvider: initialCfg.provider,
      repoHasGcp: Boolean(initialCfg.gcp),
    })
    const cfg = readConfig(repo, providerName)
    const provider = makeProvider({
      provider: providerName,
      cliGcp,
      batchProvider: batch?.provider,
      batchGcp: batch?.gcp,
      repoCfg: cfg,
    })
    const tree = await pack(repo, cfg.ignore)
    if (batch) {
      const had = batch.jobs.map((j) => j.name).join('\n'), has = jobs.map((j) => j.name).join('\n')
      if (had !== has) throw new Error(`${out} holds batch ${batch.id} of other jobs: pick it up with \`supercomputer batch fetch ${v.out}\`, or use a new --out`)
      log(`batch ${batch.id}: picked up from ${join(out, 'batch.json')}`)
    } else {
      if (v.size) cfg.size = sizeOf(v.size)
      for (const kv of v.env!) {
        const i = kv.indexOf('=')
        if (i < 1) throw new Error(`--env K=V (got ${kv})`)
        cfg.image.env[kv.slice(0, i)] = kv.slice(i + 1)
      }
      batch = newBatch(
        jobs,
        cfg,
        tree,
        {
          maxBoxes: count(v['max-boxes']!, '--max-boxes'),
          maxAttempts: count(v['max-attempts']!, '--max-attempts'),
          strictOnce: v['strict-once']!,
          timing: v.timing!,
        },
        await lockedSizes(cfg, jobs, provider),
        batchProviderMeta(provider),
      )
      log(`batch ${batch.id}: ${jobs.length} jobs, tree ${tree.hash} (${tree.files} files, ${(tree.bytes / 1e6).toFixed(1)} MB); provider ${provider.describe()}; results in ${out}`)
    }
    return run(batch, tree.hash === batch.tree ? tree : undefined, {
      out,
      poll: seconds(v.poll!),
      keep: seconds(v.keep!),
      holdKeep: seconds(v['hold-keep']!),
      log,
      provider,
    })
  }
  // Controller-less (src/peer.ts): the batch in a ledger, its boxes running it with no client.
  if (cmd === 'launch') {
    const {values: v} = parseArgs({
      args: rest,
      options: {
        jobs: {type: 'string'},
        ledger: {type: 'string'},
        'max-boxes': {type: 'string', default: '50'},
        'max-attempts': {type: 'string', default: '3'},
        size: {type: 'string'},
        timing: {type: 'boolean', default: false},
        'strict-once': {type: 'boolean', default: false},
        keep: loop.keep,
        'hold-keep': loop['hold-keep'],
        ...providerOpts,
      },
    })
    if (!v.jobs || !v.ledger) throw new Error('launch needs --jobs FILE and --ledger OWNER/REPO')
    const repo = await root(process.cwd())
    const cliGcp = extractCliGcp(v)
    const initialCfg = readConfig(repo)
    const providerName = resolveProvider({
      cliProvider: v.provider,
      cliGcp,
      repoProvider: initialCfg.provider,
      repoHasGcp: Boolean(initialCfg.gcp),
    })
    const cfg = readConfig(repo, providerName)
    const provider = makeProvider({provider: providerName, cliGcp, repoCfg: cfg})
    // (the warm pool reaps itself on the way in and out, as a run does; a controller-less batch's boxes are never its)
    const keep = seconds(v.keep!), holdKeep = seconds(v['hold-keep']!)
    await reapOnce(keep, log, new Set(), {holdKeep, provider}).catch(() => undefined)
    if (v.size) cfg.size = sizeOf(v.size)
    const tree = await pack(repo, cfg.ignore)
    const where = await launch(
      readJobs(resolve(v.jobs)),
      cfg,
      tree,
      {
        maxBoxes: count(v['max-boxes']!, '--max-boxes'),
        maxAttempts: count(v['max-attempts']!, '--max-attempts'),
        strictOnce: v['strict-once']!,
        timing: v.timing!,
      },
      v.ledger,
      log,
      provider,
    )
    console.log(where)
    const after = await reapOnce(keep, log, new Set(), {holdKeep, provider}).catch(() => undefined)
    if (after && (after.remainingPaused > 0 || after.remainingHeld > 0)) ensureReaper(keep, holdKeep, log, {provider})
    log(`launched: the boxes run the batch now, this machine may go; results: supercomputer batch fetch --ledger ${where} --out DIR`)
    return 0
  }
  if (cmd === 'peer') {
    const {values: v} = parseArgs({
      args: rest,
      options: {ledger: {type: 'string'}, slot: {type: 'string'}, name: {type: 'string'}, poll: {type: 'string', default: '3s'}, ...providerOpts},
    })
    if (!v.ledger || v.slot === undefined || !v.name) throw new Error('peer needs --ledger, --slot and --name')
    const cliGcp = extractCliGcp(v)
    const provider = v.provider || Object.keys(cliGcp).length ? makeProvider({cliProvider: v.provider, cliGcp}) : undefined
    await peer(v.ledger, {slot: Number(v.slot), name: v.name}, {log, poll: seconds(v.poll!), provider})
    return 0
  }
  if (cmd === 'batch' && rest[0] === 'fetch' && rest.includes('--ledger')) {
    const {values: v} = parseArgs({args: rest.slice(1), options: {ledger: {type: 'string'}, out: {type: 'string'}}})
    if (!v.ledger || !v.out) throw new Error('batch fetch --ledger OWNER/REPO#BATCH needs --out DIR')
    return fetchLedger(v.ledger, resolve(v.out), log)
  }
  if (cmd === 'batch' && rest[0] === 'fetch') {
    const {values: v, positionals: p} = parseArgs({args: rest.slice(1), allowPositionals: true, options: {...loop, ...providerOpts}})
    if (p.length !== 1) throw new Error("batch fetch needs the batch's --out directory")
    const out = resolve(p[0]!)
    const batch = readBatch(out)
    if (!batch) throw new Error(`no batch.json in ${out}`)
    const cliGcp = extractCliGcp(v)
    const provider = makeProvider({
      cliProvider: v.provider,
      cliGcp,
      batchProvider: batch.provider,
      batchGcp: batch.gcp,
      repoCfg: batch.cfg,
    })
    // (its tree again, to send to a box that lacks it, when run from the repo it was packed from)
    const repo = await root(process.cwd()).catch(() => undefined)
    const tree = repo ? await pack(repo, batch.cfg.ignore).catch(() => undefined) : undefined
    log(`batch ${batch.id}: picked up from ${join(out, 'batch.json')} (${provider.describe()})`)
    return run(batch, tree?.hash === batch.tree ? tree : undefined, {
      out,
      poll: seconds(v.poll!),
      keep: seconds(v.keep!),
      holdKeep: seconds(v['hold-keep']!),
      log,
      provider,
    })
  }
  if (cmd === 'status') {
    const {values: v} = parseArgs({args: rest, options: {all: {type: 'boolean', default: false}, ...providerOpts}})
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg})
    const filter: Record<string, string> = v.all ? {sc: '1'} : {sc: '1', sc_owner: owner()}
    const pool = await provider.list(filter)
    const by = Map.groupBy(pool, (b) => {
      const shape = b.machineType ? `${b.machineType} (${b.vcpus ?? '?'}x${Math.round((b.memMiB ?? 0) / 1024)})` : `${b.vcpus ?? '?'}x${(b.memMiB ?? 0) / 1024}`
      const extra = [b.zone, b.spot ? 'spot' : '', b.metadata?.sc_image ?? ''].filter(Boolean).join('  ')
      return `${b.state.padEnd(10)} ${shape.padEnd(24)} ${extra}`
    })
    console.log(`provider ${provider.describe()} | client ${owner()}: ${pool.length} boxes`)
    for (const [k, bs] of by) console.log(`  ${String(bs.length).padStart(4)}  ${k}`)
    return 0
  }
  if (cmd === 'reap') {
    const {values: v} = parseArgs({
      args: rest,
      options: {keep: loop.keep, 'hold-keep': loop['hold-keep'], 'until-empty': {type: 'boolean', default: false}, ...providerOpts},
    })
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg})
    const keep = seconds(v.keep!), holdKeep = seconds(v['hold-keep']!)
    if (v['until-empty']) {
      await reapUntilEmpty(keep, holdKeep, log, {provider})
      return 0
    }
    const r = await reapOnce(keep, log, new Set(), {holdKeep, provider})
    log(`${r.deleted} paused boxes deleted (${provider.describe()})`)
    if (r.remainingPaused > 0 || r.remainingHeld > 0) ensureReaper(keep, holdKeep, log, {provider})
    return 0
  }
  if (cmd === 'ssh') {
    const sep = rest.indexOf('--')
    const head = sep >= 0 ? rest.slice(0, sep) : rest
    const remoteCmd = sep >= 0 ? rest.slice(sep + 1) : []
    const {values: v, positionals: p} = parseArgs({args: head, allowPositionals: true, options: {...providerOpts}})
    if (p.length < 1) throw new Error('ssh needs BOX [-- CMD...]')
    const box = p[0]!
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg})
    return provider.streamExec(box, [...p.slice(1), ...remoteCmd])
  }
  if (cmd === 'logs') {
    const {values: v, positionals: p} = parseArgs({
      args: rest,
      allowPositionals: true,
      options: {batch: {type: 'string'}, job: {type: 'string'}, follow: {type: 'boolean', default: false}, lines: {type: 'string', default: '200'}, ...providerOpts},
    })
    if (p.length !== 1) throw new Error('logs needs BOX [--batch ID] [--job NAME] [--follow]')
    const box = p[0]!
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg})
    const n = count(v.lines!, '--lines')
    const target = v.batch && v.job
      ? `~/sc/run/${v.batch}/${v.job}/log`
      : v.job
        ? `$(ls -t ~/sc/run/*/${v.job}/log 2>/dev/null | head -n 1)`
        : `$(ls -t ~/sc/run/*/*/log 2>/dev/null | head -n 1)`
    const tailFlag = v.follow ? '-f' : ''
    const script = `f=${target}; [ -n "$f" ] && [ -f "$f" ] || { echo "no job log found on box" >&2; exit 1; }; tail -n ${n} ${tailFlag} "$f"`
    return provider.streamExec(box, ['bash', '-c', script])
  }
  if (cmd === 'forward') {
    const {values: v, positionals: p} = parseArgs({args: rest, allowPositionals: true, options: {...providerOpts}})
    if (p.length !== 2) throw new Error('forward needs BOX LOCAL_PORT[:REMOTE_PORT]')
    const [box, spec] = [p[0]!, p[1]!]
    const parts = spec.split(':')
    const localPort = count(parts[0]!, 'LOCAL_PORT')
    const remotePort = parts[1] ? count(parts[1], 'REMOTE_PORT') : localPort
    const cliGcp = extractCliGcp(v)
    const repoCfg = await tryRepoConfig(v.provider ? parseProviderName(v.provider) : undefined)
    const provider = makeProvider({cliProvider: v.provider, cliGcp, repoCfg})
    log(`forwarding localhost:${localPort} -> ${box}:${remotePort} (${provider.describe()})`)
    return provider.portForward(box, localPort, remotePort)
  }
  if (cmd === 'image' && rest[0] === 'build') {
    const {values: v, positionals: p} = parseArgs({args: rest.slice(1), allowPositionals: true, options: {...providerOpts}})
    const repo = await root(process.cwd())
    const cliGcp = extractCliGcp(v)
    const initialCfg = readConfig(repo)
    const providerName = resolveProvider({
      cliProvider: v.provider,
      cliGcp,
      repoProvider: initialCfg.provider,
      repoHasGcp: Boolean(initialCfg.gcp),
    })
    const cfg = readConfig(repo, providerName)
    const provider = makeProvider({provider: providerName, cliGcp, repoCfg: cfg})
    const section = providerName === 'gcp' ? 'gcp' : 'instabox'
    const fieldName = providerName === 'gcp' ? 'image' : 'snapshot'
    const which = p[0]
    const img = which ? cfg.images[which] : cfg.image
    if (!img) throw new Error(`no [${section}.images.${which}] in supercomputer.toml`)
    if (!img.setup) throw new Error(`supercomputer.toml has no ${which ? `[${section}.images.${which}]` : `[${section}]`} setup = "path/to/setup.sh"`)
    // (a named image is built on the repo's image, its snapshot/custom image, unless it names a template of its own)
    const base = which && !img.ownTemplate ? cfg.image.snapshot ?? `template:${cfg.image.template}` : `template:${img.template}`
    if (which && !img.ownTemplate && !cfg.image.snapshot) log(`image ${which}: the repo has no [${section}] ${fieldName} yet, so it builds on the ${cfg.image.template} template alone`)
    const setup = join(repo, img.setup)
    if (!existsSync(setup)) throw new Error(`no ${img.setup}`)
    const h = new Bun.CryptoHasher('sha256').update(base.replace(/^template:/, '') + '\0').update(readFileSync(setup))
    for (const [to, from] of Object.entries(img.data).sort()) {
      if (!existsSync(join(repo, from))) throw new Error(`[${section}.images.${which}] data: no ${from} in ${repo}`)
      h.update(`\0${to}\0${await digest(join(repo, from))}`)
    }
    const hash = h.digest('hex').slice(0, 12)
    const name = `sc-${(cfg.name ?? 'repo').toLowerCase().replace(/[^a-z0-9-]/g, '-')}${which ? `-${which}` : ''}-${hash}`
    const size = cfg.size ?? sizeOf('large')
    const from = base.startsWith('template:') ? {template: base.slice(9)} : {snapshot: base}
    const box = await provider.create({
      name: `${name}-build`.slice(0, 63),
      vcpus: size.vcpus,
      memMiB: size.memMiB,
      ...from,
      meta: {sc: '1', sc_owner: owner(), sc_build: name},
      autoSuspend: '30m',
      pool: 'image-build',
    })
    log(`image ${name}: building on ${box.name} (${provider.describe()}) from ${base.replace(/^template:/, 'the template ')}`)
    try {
      await provider.exec(box.id, 'touch /tmp/sc-image-build.lock', {idempotent: true}).catch(() => undefined)
      // (the data first, at its paths, so the setup can use it; each sent as one tarball, unpacked under ~/.sc-data, moved by root)
      for (const [i, [to, from]] of Object.entries(img.data).sort().entries()) {
        const src = join(repo, from), tgz = join(tmpdir(), `sc-data-${process.pid}-${i}.tgz`)
        const dir = statSync(src).isDirectory()
        // (COPYFILE_DISABLE: macOS's tar would add a ._ file of extended attributes beside each file)
        const t = Bun.spawnSync(['tar', '-czf', tgz, '-C', dir ? src : dirname(src), dir ? '.' : basename(src)], {stderr: 'pipe', env: {...process.env, COPYFILE_DISABLE: '1'}})
        if (t.exitCode !== 0) throw new Error(`tar ${from}: ${t.stderr}`)
        log(`image ${name}: ${from} -> ${to} (${(statSync(tgz).size / 1e6).toFixed(1)} MB)`)
        const tmp = `~/.sc-data/${i}`
        try {
          const r = await provider.exec(box.id, `rm -rf ${tmp} && mkdir -p ${tmp}`)
          if (r.exitCode !== 0) throw new Error(r.stderr)
          await provider.push(box.id, tgz, provider.remotePath(`${tmp}.tgz`))
        } finally {
          rmSync(tgz, {force: true})
        }
        const what = dir ? tmp : `${tmp}/${q(basename(src))}`
        const mv = await provider.exec(
          box.id,
          `tar -xzf ${tmp}.tgz -C ${tmp} && rm ${tmp}.tgz && sudo mkdir -p "$(dirname ${q(to)})" && sudo rm -rf ${q(to)} && sudo mv ${what} ${q(to)} && sudo chown -R "$(id -un)" ${q(to)} && find ${q(to)} -type f | wc -l`,
          {timeout: 600},
        )
        if (mv.exitCode !== 0) throw new Error(`unpacking ${from} at ${to}: ${mv.stderr}`)
        log(`image ${name}: ${to}: ${mv.stdout.trim()} files`)
      }
      const rc = await provider.streamExec(box.id, ['bash', '-s'], {stdin: Bun.file(setup)})
      if (rc !== 0) throw new Error(`${img.setup} exited ${rc}`)
      await provider.exec(box.id, 'rm -rf ~/.sc-data /tmp/sc-image-build.lock', {idempotent: true})
      await provider.saveImage(box.id, name)
    } finally {
      await provider.remove(box.id).catch(() => undefined)
    }
    console.log(name)
    log(`image ${name}: saved; set ${which ? `[${section}.images.${which}]` : `[${section}]`} ${fieldName} = "${name}" in supercomputer.toml`)
    return 0
  }
  console.error(USAGE)
  return 2
}

main(process.argv.slice(2)).then(
  (code) => process.exit(code),
  (e) => {
    console.error(`supercomputer: ${e instanceof Error ? e.message : e}`)
    process.exit(1)
  },
)
