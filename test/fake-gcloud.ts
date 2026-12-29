#!/usr/bin/env bun
// Stand-in for the `gcloud` CLI, used by test/gcp.test.ts.
// State lives under $FAKE_GCLOUD_DIR:
//   vm/<name>/instance.json   GCE instance JSON
//   vm/<name>/home/           simulated VM $HOME directory
//   images.json               custom GCE images list
//   gcs/<bucket>/<path>       simulated GCS objects
//   faults.json               fault injection map: {"<kind>": ["429"|"reset"|"503"|"ssh-reset"|"timeout-after", ...]}
//   argv.log                  JSON lines of every gcloud invocation
//   calls.log                 concise call trace

import {cpSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs'
import {dirname, join} from 'node:path'

const root = process.env.FAKE_GCLOUD_DIR!
if (!root) {
  console.error('FAKE_GCLOUD_DIR is not set')
  process.exit(2)
}
mkdirSync(root, {recursive: true})

type FakeInst = {
  id: string
  name: string
  status: string
  zone: string
  machineType: string
  creationTimestamp: string
  lastStartTimestamp?: string
  lastStopTimestamp?: string
  labels: Record<string, string>
  metadata: {items: {key: string; value: string}[]}
  scheduling: {provisioningModel?: string; maxRunDuration?: {seconds: string}; instanceTerminationAction?: string}
  networkInterfaces: {networkIP: string; accessConfigs?: {natIP: string}[]}[]
}

const args = process.argv.slice(2)
writeFileSync(join(root, 'argv.log'), JSON.stringify(args) + '\n', {flag: 'a'})
const log = (s: string) => writeFileSync(join(root, 'calls.log'), s + '\n', {flag: 'a'})

const vmDir = (name: string) => join(root, 'vm', name)
const readInst = (name: string): FakeInst | undefined => {
  const f = join(vmDir(name), 'instance.json')
  return existsSync(f) ? (JSON.parse(readFileSync(f, 'utf8')) as FakeInst) : undefined
}
const writeInst = (inst: FakeInst) => {
  mkdirSync(join(vmDir(inst.name), 'home'), {recursive: true})
  writeFileSync(join(vmDir(inst.name), 'instance.json'), JSON.stringify(inst))
}
const allInsts = (): FakeInst[] => {
  const d = join(root, 'vm')
  if (!existsSync(d)) return []
  return readdirSync(d)
    .map(readInst)
    .filter((x): x is FakeInst => Boolean(x))
}

function flag(name: string): string | undefined {
  for (let i = 0; i < args.length; i++) {
    if (args[i] === name) return args[i + 1]
    if (args[i]!.startsWith(`${name}=`)) return args[i]!.slice(name.length + 1)
  }
  return undefined
}
const hasFlag = (name: string) => args.includes(name)

function parseKv(raw: string | undefined): Record<string, string> {
  const out: Record<string, string> = {}
  if (!raw) return out
  for (const part of raw.split(',')) {
    const idx = part.indexOf('=')
    if (idx > 0) out[part.slice(0, idx)] = part.slice(idx + 1)
  }
  return out
}

const FAULT_MSGS: Record<string, string> = {
  '429': 'ERROR: (gcloud.compute) RATE_LIMIT_EXCEEDED: Quota exceeded for quota metric (429 Too Many Requests)',
  '503': 'ERROR: (gcloud.compute) 503 Service Unavailable',
  reset: 'ERROR: (gcloud.compute) Connection reset by peer',
  'ssh-reset': 'ssh: connect to host 34.0.0.1 port 22: Connection reset by peer\nERROR: (gcloud.compute.ssh) [/usr/bin/ssh] exited with return code [255].',
  'timeout-after': 'ERROR: (gcloud.compute) Operation timed out',
}

function nextFault(kind: string): string | undefined {
  const f = join(root, 'faults.json')
  if (!existsSync(f)) return undefined
  const faults = JSON.parse(readFileSync(f, 'utf8')) as Record<string, string[]>
  const list = faults[kind]
  if (!list || !list.length) return undefined
  const mode = list.shift()!
  writeFileSync(f, JSON.stringify(faults))
  log(`fault ${kind} ${mode}`)
  return mode
}

function fail(msg: string, code = 1): never {
  process.stderr.write(`${msg}\n`)
  process.exit(code)
}

const g0 = args[0]
const g1 = args[1]
const g2 = args[2]
const g3 = args[3]

if (g0 === 'config' && g1 === 'get-value') {
  const key = g2!
  const cfgPath = join(root, 'gcloud-config.json')
  const cfg = existsSync(cfgPath) ? (JSON.parse(readFileSync(cfgPath, 'utf8')) as Record<string, string>) : {}
  console.log(cfg[key] ?? '(unset)')
  process.exit(0)
}

if (g0 === 'auth' && g1 === 'list') {
  const acct = process.env.FAKE_GCLOUD_ACCOUNT ?? 'tester@example.com'
  if (acct) console.log(acct)
  process.exit(0)
}

if (g0 === 'services' && g1 === 'list') {
  const svcs = process.env.FAKE_GCLOUD_APIS ?? 'compute.googleapis.com\niap.googleapis.com\nstorage.googleapis.com'
  console.log(svcs)
  process.exit(0)
}

if (g0 === 'compute' && g1 === 'networks' && g2 === 'list') {
  console.log(process.env.FAKE_GCLOUD_NETWORKS ?? 'default')
  process.exit(0)
}

if (g0 === 'storage') {
  const gcsPath = (uri: string) => join(root, 'gcs', uri.replace(/^gs:\/\//, ''))
  if (g1 === 'buckets' && g2 === 'describe') {
    const uri = args.find((a) => a.startsWith('gs://'))!
    const bkt = uri.replace(/^gs:\/\//, '').split('/')[0]!
    if (process.env.FAKE_GCS_FAIL === '1') fail(`ERROR: bucket ${bkt} not found`)
    console.log(bkt)
    process.exit(0)
  }
  if (g1 === 'ls') {
    const uri = args.find((a) => a.startsWith('gs://'))!
    const p = gcsPath(uri)
    if (!existsSync(p)) fail(`ERROR: One or more URLs matched no objects: ${uri}`)
    console.log(uri)
    process.exit(0)
  }
  if (g1 === 'cp') {
    if (process.env.FAKE_GCS_FAIL === '1') fail('ERROR: (gcloud.storage.cp) AccessDeniedException: 403')
    const positionals = args.slice(2).filter((a, i, arr) => !a.startsWith('--') && arr[i - 1] !== '--project')
    const [src, dst] = [positionals[0]!, positionals[1]!]
    const from = src.startsWith('gs://') ? gcsPath(src) : src
    const to = dst.startsWith('gs://') ? gcsPath(dst) : dst
    mkdirSync(dirname(to), {recursive: true})
    cpSync(from, to)
    log(`storage-cp ${src} ${dst}`)
    process.exit(0)
  }
  if (g1 === 'rm') {
    const uri = args.find((a) => a.startsWith('gs://'))!
    rmSync(gcsPath(uri), {force: true})
    process.exit(0)
  }
}

if (g0 === 'compute' && g1 === 'images') {
  const imgFile = join(root, 'images.json')
  const imgs: {name: string; status: string}[] = existsSync(imgFile) ? JSON.parse(readFileSync(imgFile, 'utf8')) : []
  if (g2 === 'list') {
    console.log(JSON.stringify(imgs))
    process.exit(0)
  }
  if (g2 === 'create') {
    const name = g3!
    imgs.push({name, status: 'READY'})
    writeFileSync(imgFile, JSON.stringify(imgs))
    log(`image-create ${name}`)
    console.log(JSON.stringify({name, status: 'READY'}))
    process.exit(0)
  }
}

if (g0 === 'compute' && g1 === 'instances') {
  if (g2 === 'create') {
    const fault = nextFault('create')
    if (fault && fault !== 'timeout-after') fail(FAULT_MSGS[fault] ?? fault)
    const name = g3!
    if (readInst(name)) fail(`ERROR: (gcloud.compute.instances.create) The resource '${name}' already exists (ALREADY_EXISTS)`)
    const zone = flag('--zone') ?? 'us-central1-a'
    const mt = flag('--machine-type') ?? 'e2-standard-2'
    const labels = parseKv(flag('--labels'))
    const md = parseKv(flag('--metadata'))
    const now = new Date().toISOString()
    const noAddr = hasFlag('--no-address')
    const maxDur = flag('--max-run-duration')
    const inst: FakeInst = {
      id: String(Math.floor(Math.random() * 1e15)),
      name,
      status: 'RUNNING',
      zone: `https://www.googleapis.com/compute/v1/projects/p/zones/${zone}`,
      machineType: `https://www.googleapis.com/compute/v1/projects/p/zones/${zone}/machineTypes/${mt}`,
      creationTimestamp: now,
      lastStartTimestamp: now,
      labels,
      metadata: {items: Object.entries(md).map(([key, value]) => ({key, value}))},
      scheduling: {
        provisioningModel: flag('--provisioning-model') ?? 'STANDARD',
        ...(maxDur ? {maxRunDuration: {seconds: maxDur.replace(/s$/, '')}} : {}),
        ...(flag('--instance-termination-action') ? {instanceTerminationAction: flag('--instance-termination-action')} : {}),
      },
      networkInterfaces: [{networkIP: '10.128.0.2', ...(noAddr ? {} : {accessConfigs: [{natIP: '34.1.2.3'}]})}],
    }
    writeInst(inst)
    log(`create ${name} mt=${mt} zone=${zone} spot=${inst.scheduling.provisioningModel === 'SPOT'}`)
    if (fault === 'timeout-after') fail(FAULT_MSGS['timeout-after']!)
    console.log(JSON.stringify([inst]))
    process.exit(0)
  }

  if (g2 === 'list') {
    const fault = nextFault('list')
    if (fault) fail(FAULT_MSGS[fault] ?? fault)
    const filter = flag('--filter') ?? ''
    const preds = filter
      .split(/\s+AND\s+/)
      .map((s) => s.trim())
      .filter(Boolean)
      .map((p) => {
        const m = /^labels\.([a-z0-9_-]+)=(.+)$/.exec(p)
        return m ? {k: m[1]!, v: m[2]!} : undefined
      })
      .filter((x): x is {k: string; v: string} => Boolean(x))
    const matched = allInsts().filter((inst) => preds.every(({k, v}) => inst.labels[k] === v))
    console.log(JSON.stringify(matched))
    process.exit(0)
  }

  if (g2 === 'describe') {
    const fault = nextFault('describe')
    if (fault) fail(FAULT_MSGS[fault] ?? fault)
    const name = g3!
    const inst = readInst(name)
    if (!inst) fail(`ERROR: (gcloud.compute.instances.describe) Could not fetch resource: The resource '${name}' was not found`)
    console.log(JSON.stringify(inst))
    process.exit(0)
  }

  if (g2 === 'stop') {
    const fault = nextFault('stop')
    if (fault && fault !== 'timeout-after') fail(FAULT_MSGS[fault] ?? fault)
    const name = g3!
    const inst = readInst(name)
    if (!inst) fail(`ERROR: resource '${name}' was not found`)
    inst.status = 'TERMINATED'
    inst.lastStopTimestamp = new Date().toISOString()
    writeInst(inst)
    log(`stop ${name}`)
    if (fault === 'timeout-after') fail(FAULT_MSGS['timeout-after']!)
    process.exit(0)
  }

  if (g2 === 'start') {
    const fault = nextFault('start')
    if (fault && fault !== 'timeout-after') fail(FAULT_MSGS[fault] ?? fault)
    const name = g3!
    const inst = readInst(name)
    if (!inst) fail(`ERROR: resource '${name}' was not found`)
    inst.status = 'RUNNING'
    inst.lastStartTimestamp = new Date().toISOString()
    writeInst(inst)
    log(`start ${name}`)
    if (fault === 'timeout-after') fail(FAULT_MSGS['timeout-after']!)
    process.exit(0)
  }

  if (g2 === 'delete') {
    const fault = nextFault('delete')
    if (fault && fault !== 'timeout-after') fail(FAULT_MSGS[fault] ?? fault)
    const name = g3!
    if (!readInst(name)) fail(`ERROR: resource '${name}' was not found`)
    rmSync(vmDir(name), {recursive: true, force: true})
    log(`delete ${name} disks=${flag('--delete-disks') ?? 'default'}`)
    if (fault === 'timeout-after') fail(FAULT_MSGS['timeout-after']!)
    process.exit(0)
  }
}

if (g0 === 'compute' && g1 === 'ssh') {
  const fault = nextFault('ssh')
  if (fault) fail(FAULT_MSGS[fault] ?? fault, 255)
  const name = g2!
  const inst = readInst(name)
  if (!inst) fail(`ERROR: (gcloud.compute.ssh) resource '${name}' was not found`, 1)
  if (inst.status !== 'RUNNING') fail(`ERROR: (gcloud.compute.ssh) instance '${name}' is ${inst.status}`, 255)
  const iap = hasFlag('--tunnel-through-iap')
  // Private VM without external IP rejects direct SSH unless --tunnel-through-iap is used.
  const hasNat = Boolean(inst.networkInterfaces[0]?.accessConfigs?.[0]?.natIP)
  if (!hasNat && !iap) {
    fail('ssh: connect to host 10.128.0.2 port 22: Connection timed out\nERROR: (gcloud.compute.ssh) exited with return code [255].', 255)
  }
  const cmdStr = flag('--command')
  if (!cmdStr) process.exit(0)
  const home = join(vmDir(name), 'home')
  mkdirSync(home, {recursive: true})
  const stdinBytes = await new Response(Bun.stdin.stream()).arrayBuffer()
  const p = Bun.spawnSync(['bash', '-c', cmdStr], {
    cwd: home,
    env: {...process.env, HOME: home, FAKE_GCLOUD_DIR: root},
    stdin: stdinBytes.byteLength > 0 ? new Uint8Array(stdinBytes) : 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  })
  log(`ssh ${name} iap=${iap} rc=${p.exitCode}`)
  process.stdout.write(p.stdout)
  process.stderr.write(p.stderr)
  process.exit(p.exitCode)
}

if (g0 === 'compute' && g1 === 'scp') {
  const fault = nextFault('scp')
  if (fault) fail(FAULT_MSGS[fault] ?? fault, 1)
  const iap = hasFlag('--tunnel-through-iap')
  // Last two non-flag arguments are src and dst
  const positional: string[] = []
  const valueFlags = new Set(['--project', '--zone', '--scp-flag'])
  for (let i = 2; i < args.length; i++) {
    const a = args[i]!
    if (valueFlags.has(a)) {
      i++
      continue
    }
    if (a.startsWith('--')) continue
    positional.push(a)
  }
  const [src, dst] = [positional[0]!, positional[1]!]
  const resolveSide = (spec: string): {local: string; inst?: FakeInst} => {
    const idx = spec.indexOf(':')
    if (idx > 0 && !spec.startsWith('/')) {
      const vm = spec.slice(0, idx)
      const rel = spec.slice(idx + 1).replace(/^~\/?/, '')
      const inst = readInst(vm)
      if (!inst) fail(`ERROR: (gcloud.compute.scp) resource '${vm}' was not found`)
      const hasNat = Boolean(inst.networkInterfaces[0]?.accessConfigs?.[0]?.natIP)
      if (!hasNat && !iap) fail('ERROR: (gcloud.compute.scp) Connection timed out')
      return {local: join(vmDir(vm), 'home', rel), inst}
    }
    return {local: spec}
  }
  const from = resolveSide(src)
  const to = resolveSide(dst)
  if (!existsSync(from.local)) fail(`ERROR: (gcloud.compute.scp) no such file ${from.local}`)
  mkdirSync(dirname(to.local), {recursive: true})
  cpSync(from.local, to.local, {recursive: true})
  log(`scp ${src} -> ${dst} iap=${iap}`)
  process.exit(0)
}

fail(`fake-gcloud: unhandled command: ${args.join(' ')}`, 2)
