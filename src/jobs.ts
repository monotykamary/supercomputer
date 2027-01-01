// A jobs file and a repo's supercomputer.toml, read for GCP Compute Engine (primary) and Instabox (optional).

import {existsSync, readFileSync} from 'node:fs'
import {join} from 'node:path'
import {type GcpConfig, parseProviderName} from './config.ts'
import type {ProviderName} from './provider.ts'

export type Job = {
  name: string
  cmd: string
  cwd: string
  cpu: number
  memory: number // MiB
  timeout: number // seconds
  env: Record<string, string>
  gpu?: string // a100, a100:2, l4, t4, h100
  size?: Size // vm_type's, when the job names one
  group?: string // distinct_vm_group: each member on a different box
  image?: string // one of supercomputer.toml's [instabox.images]; else the repo's snapshot
}

export type Size = {vcpus: number; memMiB: number}

// instabox's sizes (Team: all of them), smallest first; boat's vm_type names mapped onto them.
export const SIZES: Size[] = [
  {vcpus: 2, memMiB: 4096},
  {vcpus: 4, memMiB: 8192},
  {vcpus: 8, memMiB: 16384},
  {vcpus: 16, memMiB: 32768},
  {vcpus: 32, memMiB: 65536},
]
// GCE standard tiers (4 GiB/vCPU: e2/n2/n2d/c2d/c3-standard-N).
export const GCP_SIZES: Size[] = [
  {vcpus: 2, memMiB: 8192},
  {vcpus: 4, memMiB: 16384},
  {vcpus: 8, memMiB: 32768},
  {vcpus: 16, memMiB: 65536},
  {vcpus: 32, memMiB: 131072},
]
export const sizeTable = (provider?: ProviderName): Size[] => (provider === 'gcp' ? GCP_SIZES : SIZES)
const VM_TYPES: Record<string, Size> = {small: SIZES[0]!, default: SIZES[1]!, large: SIZES[2]!, xlarge: SIZES[3]!, '2xlarge': SIZES[4]!}
const GCP_VM_TYPES: Record<string, Size> = {small: GCP_SIZES[0]!, default: GCP_SIZES[1]!, large: GCP_SIZES[2]!, xlarge: GCP_SIZES[3]!, '2xlarge': GCP_SIZES[4]!}

export function sizeOf(name: string, provider?: ProviderName): Size {
  const m = /^(\d+)x(\d+)$/.exec(name)
  const table = sizeTable(provider)
  const named = provider === 'gcp' ? GCP_VM_TYPES : VM_TYPES
  const s = m
    ? table.find((x) => x.vcpus === Number(m[1]) && x.memMiB === Number(m[2]) * 1024) ??
      SIZES.find((x) => x.vcpus === Number(m[1]) && x.memMiB === Number(m[2]) * 1024)
    : named[name]
  if (!s) throw new Error(`unknown size ${name}: one of ${Object.keys(VM_TYPES).join(', ')} or ${table.map((x) => `${x.vcpus}x${x.memMiB / 1024}`).join(', ')}`)
  return s
}

// The smallest size that holds the job (a few hundred MiB of the box's memory left to the system).
export function fits(job: Job, provider?: ProviderName): Size {
  if (job.size) return job.size
  const table = sizeTable(provider)
  const s = table.find((s) => s.vcpus >= Math.ceil(job.cpu) && s.memMiB - 512 >= job.memory)
  if (!s) throw new Error(`${job.name}: no ${provider === 'gcp' ? 'gcp' : 'instabox'} size holds ${job.cpu} vCPUs and ${job.memory} MiB`)
  return s
}

const REFUSED = ['backend', 'runtime', 'cpu_model']

export function readJobs(file: string): Job[] {
  const raw = JSON.parse(readFileSync(file, 'utf8')) as Record<string, unknown>[]
  if (!Array.isArray(raw)) throw new Error(`${file}: a jobs file is a JSON array`)
  const seen = new Set<string>()
  return raw.map((j, i) => {
    const name = String(j.name ?? '')
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/.test(name)) throw new Error(`${file}[${i}]: name ${JSON.stringify(name)}: letters, digits, . _ -`)
    if (seen.has(name)) throw new Error(`${file}: two jobs named ${name}`)
    seen.add(name)
    if (typeof j.cmd !== 'string' || !j.cmd) throw new Error(`${name}: no cmd`)
    for (const k of REFUSED)
      if (j[k] !== undefined)
        throw new Error(`${name}: "${k}" is not instabox's: a box is the repo's snapshot (or one of [instabox.images]), a CPU model is not exposed (lscpu says "AMD EPYC"), and GPUs are "gpu"`)
    const vm = j.vm_type === undefined ? undefined : sizeOf(String(j.vm_type))
    return {
      name,
      cmd: j.cmd,
      cwd: String(j.cwd ?? '.'),
      cpu: Number(j.cpu ?? 1),
      memory: Number(j.memory ?? 1024),
      timeout: Number(j.timeout ?? 3600),
      env: (j.env ?? {}) as Record<string, string>,
      gpu: j.gpu === undefined ? undefined : typeof j.gpu === 'string' ? j.gpu : `${(j.gpu as {type: string}).type}:${(j.gpu as {count?: number}).count ?? 1}`,
      size: vm,
      group: j.distinct_vm_group === undefined ? undefined : String(j.distinct_vm_group),
      image: j.image === undefined || j.image === 'default' ? undefined : String(j.image),
    }
  })
}

// A box's image: an instabox snapshot (or a template), with what jobs on it add to PATH and the environment. A named
// image may have its own `setup` and `data` (a box path for each local file or folder, relative to the repo):
// `supercomputer image build NAME` puts the data at its paths on a box of the repo's image, runs the setup after it,
// and saves the snapshot.
export type Image = {snapshot?: string; template: string; path: string[]; env: Record<string, string>; setup?: string; data: Record<string, string>; ownTemplate?: boolean}

// Build outputs kept on each box between jobs and batches: either a keyed file cache (e.g. a Lean library's .olean
// files, restored when inputs+salt match) or a persistent per-box directory exported via `env` (e.g. CARGO_TARGET_DIR).
export type Cache = {name: string; dir: string; inputs: string[]; outputs: string[]; salt: string; env?: string}

export type Config = {
  name?: string
  provider?: ProviderName
  gcp?: GcpConfig
  ignore: string[]
  pre: string
  size?: Size
  setup?: string
  image: Image
  images: Record<string, Image>
  caches: Cache[]
}

function parseGcpSection(g: Record<string, any>): GcpConfig {
  const out: GcpConfig = {}
  if (typeof g.project === 'string' && g.project.trim()) out.project = g.project.trim()
  if (typeof g.zone === 'string' && g.zone.trim()) out.zone = g.zone.trim()
  if (typeof g.region === 'string' && g.region.trim()) out.region = g.region.trim()
  if (typeof g.machine_family === 'string' && g.machine_family.trim()) out.machineFamily = g.machine_family.trim()
  if (typeof g.spot === 'boolean') out.spot = g.spot
  if (g.iap === 'auto' || typeof g.iap === 'boolean') out.iap = g.iap
  if (typeof g.no_external_ip === 'boolean') out.noExternalIp = g.no_external_ip
  if (typeof g.network === 'string' && g.network.trim()) out.network = g.network.trim()
  if (typeof g.subnet === 'string' && g.subnet.trim()) out.subnet = g.subnet.trim()
  if (typeof g.service_account === 'string' && g.service_account.trim()) out.serviceAccount = g.service_account.trim()
  if (typeof g.disk_size_gb === 'number') out.diskSizeGb = g.disk_size_gb
  if (typeof g.disk_type === 'string' && g.disk_type.trim()) out.diskType = g.disk_type.trim()
  if (typeof g.image_family === 'string' && g.image_family.trim()) out.imageFamily = g.image_family.trim()
  if (typeof g.image_project === 'string' && g.image_project.trim()) out.imageProject = g.image_project.trim()
  if (typeof g.auto_stop === 'string' && g.auto_stop.trim()) out.autoStop = g.auto_stop.trim()
  if (typeof g.bucket === 'string' && g.bucket.trim()) out.bucket = g.bucket.trim()
  return out
}

// supercomputer.toml at the repo's root:
//   name = "repo"
//   provider = "gcp"                       (optional: "gcp" default when gcloud configured, or "instabox")
//   [run] pre = "export X=1; "             (before every job's cmd)
//   [gcp]                                  (Google Cloud Compute Engine settings)
//   zone = "us-central1-a"                 (or region = "us-central1"; project resolved from env / gcloud config)
//   machine_family = "e2"                  (e2, n2, n2d, c3)
//   spot = false                           (Spot VMs)
//   iap = "auto"                           ("auto", true, false)
//   bucket = ""                            (optional GCS bucket for fast tree/artifact sync)
//   auto_stop = "15m"                      (idle auto-stop timeout on GCE VMs)
//   setup = "supercomputer/setup.sh"       (`supercomputer image build` creates a custom GCE image)
//   image = "sc-repo-0123456789ab"         (custom GCE image built by `supercomputer image build`)
//   size = "large", path = ["~/.bun/bin"], env = {A = "1"}, ignore = ["runs/**"]
//   [gcp.images.bench] setup = "...", data = {"/bench" = "data/bench"}
//   [instabox]                             (optional secondary provider; full backward compatibility)
//   [[cache]] name, dir, modules, inputs = "{m}.lean", outputs = "{m}.olean", salt
export function readConfig(root: string, providerHint?: ProviderName): Config {
  const f = join(root, 'supercomputer.toml')
  const t = (existsSync(f) ? Bun.TOML.parse(readFileSync(f, 'utf8')) : {}) as Record<string, any>
  for (const k of ['boat', 'modal', 'treadmill', 'gpu', 'runpod'])
    if (t[k] !== undefined) throw new Error(`${f}: [${k}] is the old supercomputer's; use [gcp] (primary) or [instabox]`)

  const declaredProvider = t.provider !== undefined ? parseProviderName(String(t.provider)) : undefined
  const gcpRaw = t.gcp as Record<string, any> | undefined
  const ibRaw = t.instabox as Record<string, any> | undefined
  const useGcp = providerHint ? providerHint === 'gcp' : Boolean(gcpRaw && declaredProvider !== 'instabox')
  const sectionName = useGcp ? 'gcp' : 'instabox'
  const sec = (useGcp ? gcpRaw : ibRaw) ?? {}
  // When running on GCP against a repo that only configured [instabox], inherit portable fields (ignore, size, path,
  // env, setup) without inheriting Instabox-specific snapshot names.
  const fallback = useGcp && !gcpRaw && ibRaw ? ibRaw : {}

  const defaultTemplate = useGcp ? (sec.image_family ?? 'ubuntu-2404-lts-amd64') : 'universal'
  const image: Image = {
    snapshot: sec.image ?? sec.snapshot,
    template: sec.template ?? sec.image_family ?? defaultTemplate,
    path: sec.path ?? fallback.path ?? [],
    env: sec.env ?? fallback.env ?? {},
    setup: sec.setup ?? fallback.setup,
    data: {},
  }
  const images: Record<string, Image> = {}
  const rawImages = (sec.images ?? {}) as Record<string, any>
  for (const [k, v] of Object.entries(rawImages)) {
    if (!/^[a-z0-9][a-z0-9-]*$/.test(k)) throw new Error(`${f}: [${sectionName}.images.${k}]: a name of lowercase letters, digits and dashes`)
    const data: Record<string, string> = {}
    for (const [path, from] of Object.entries((v.data ?? {}) as Record<string, unknown>)) {
      // (a trailing slash dropped: "/bench/" is /bench; never / itself, which the copy would replace)
      const to = path.replace(/\/+$/, '')
      if (!path.startsWith('/') || !to || to.split('/').some((p) => p === '..' || p === '.') || typeof from !== 'string')
        throw new Error(`${f}: [${sectionName}.images.${k}] data: "/absolute/box/path" = "path/in/the/repo" (not "/" itself)`)
      data[to] = from
    }
    if (Object.keys(data).length && !v.setup) throw new Error(`${f}: [${sectionName}.images.${k}] has data but no setup: its snapshot is built by \`supercomputer image build ${k}\``)
    const imgSnap = v.image ?? v.snapshot
    const imgTmpl = v.template ?? v.image_family
    images[k] = {
      snapshot: imgSnap ?? (v.setup ? undefined : image.snapshot),
      template: imgTmpl ?? image.template,
      ownTemplate: imgTmpl !== undefined,
      path: [...(v.path ?? []), ...image.path],
      env: {...image.env, ...(v.env ?? {})},
      setup: v.setup,
      data,
    }
  }
  const caches = ((t.cache ?? []) as Record<string, any>[]).map((c): Cache => {
    if (c.env !== undefined) {
      const envName = String(c.env).trim()
      if (!c.name || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(envName))
        throw new Error(`${f}: an env [[cache]] needs name and a valid env variable name`)
      return {name: String(c.name), dir: '', inputs: [], outputs: [], salt: String(c.salt ?? ''), env: envName}
    }
    const mods: string[] = c.modules ?? ['']
    const each = (p: string | string[] | undefined) => [p ?? []].flat().flatMap((x) => mods.map((m) => String(x).replaceAll('{m}', m)))
    if (!c.name || !c.dir || !c.inputs || !c.outputs) throw new Error(`${f}: a [[cache]] needs name, dir, inputs and outputs (or name and env)`)
    return {name: String(c.name), dir: String(c.dir), inputs: each(c.inputs), outputs: each(c.outputs), salt: String(c.salt ?? '')}
  })
  const sizeVal = sec.size ?? fallback.size
  const cfg: Config = {
    name: t.name,
    ignore: sec.ignore ?? fallback.ignore ?? [],
    pre: t.run?.pre ?? '',
    size: sizeVal ? sizeOf(String(sizeVal), useGcp ? 'gcp' : 'instabox') : undefined,
    setup: sec.setup ?? fallback.setup,
    image,
    images,
    caches,
  }
  if (declaredProvider !== undefined) cfg.provider = declaredProvider
  if (gcpRaw !== undefined) cfg.gcp = parseGcpSection(gcpRaw)
  return cfg
}
