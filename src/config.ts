// User-level configuration (~/.config/supercomputer/config.toml), GCP project/zone/option resolution (never
// hardcoding any project ID), and active compute provider selection (GCP primary/default when configured, Instabox
// as optional secondary provider).

import {existsSync, mkdirSync, readFileSync, writeFileSync} from 'node:fs'
import {homedir} from 'node:os'
import {dirname, join} from 'node:path'
import type {ProviderName} from './provider.ts'

export type IapMode = 'auto' | boolean

export type GcpConfig = {
  project?: string
  zone?: string
  region?: string
  machineFamily?: string
  spot?: boolean
  iap?: IapMode
  noExternalIp?: boolean
  network?: string
  subnet?: string
  serviceAccount?: string
  diskSizeGb?: number
  diskType?: string
  imageFamily?: string
  imageProject?: string
  autoStop?: string
  bucket?: string
}

export type ResolvedGcpConfig = {
  project: string
  zone: string
  region: string
  machineFamily: string
  spot: boolean
  iap: IapMode
  noExternalIp: boolean
  network?: string
  subnet?: string
  serviceAccount?: string
  diskSizeGb: number
  diskType: string
  imageFamily: string
  imageProject: string
  autoStop: string
  bucket?: string
}

export type UserConfig = {
  provider?: ProviderName
  gcp?: GcpConfig
}

export function userConfigPath(): string {
  if (process.env.SC_CONFIG_FILE) return process.env.SC_CONFIG_FILE
  const base = process.env.XDG_CONFIG_HOME ?? join(homedir(), '.config')
  return join(base, 'supercomputer', 'config.toml')
}

export function readUserConfig(): UserConfig {
  const f = userConfigPath()
  if (!existsSync(f)) return {}
  try {
    const raw = Bun.TOML.parse(readFileSync(f, 'utf8')) as Record<string, any>
    const out: UserConfig = {}
    if (raw.provider === 'gcp' || raw.provider === 'instabox') out.provider = raw.provider
    if (raw.gcp && typeof raw.gcp === 'object') {
      const g = raw.gcp as Record<string, any>
      out.gcp = {
        project: typeof g.project === 'string' && g.project.trim() ? g.project.trim() : undefined,
        zone: typeof g.zone === 'string' && g.zone.trim() ? g.zone.trim() : undefined,
        region: typeof g.region === 'string' && g.region.trim() ? g.region.trim() : undefined,
        machineFamily: typeof g.machine_family === 'string' ? g.machine_family.trim() : undefined,
        spot: typeof g.spot === 'boolean' ? g.spot : undefined,
        iap: g.iap === 'auto' || typeof g.iap === 'boolean' ? g.iap : undefined,
        noExternalIp: typeof g.no_external_ip === 'boolean' ? g.no_external_ip : undefined,
        network: typeof g.network === 'string' ? g.network.trim() : undefined,
        subnet: typeof g.subnet === 'string' ? g.subnet.trim() : undefined,
        serviceAccount: typeof g.service_account === 'string' ? g.service_account.trim() : undefined,
        diskSizeGb: typeof g.disk_size_gb === 'number' ? g.disk_size_gb : undefined,
        diskType: typeof g.disk_type === 'string' ? g.disk_type.trim() : undefined,
        imageFamily: typeof g.image_family === 'string' ? g.image_family.trim() : undefined,
        imageProject: typeof g.image_project === 'string' ? g.image_project.trim() : undefined,
        autoStop: typeof g.auto_stop === 'string' ? g.auto_stop.trim() : undefined,
        bucket: typeof g.bucket === 'string' && g.bucket.trim() ? g.bucket.trim() : undefined,
      }
    }
    return out
  } catch {
    return {}
  }
}

export function writeUserConfig(cfg: UserConfig): string {
  const f = userConfigPath()
  mkdirSync(dirname(f), {recursive: true})
  const lines: string[] = ['# supercomputer user configuration']
  if (cfg.provider) lines.push(`provider = ${JSON.stringify(cfg.provider)}`)
  if (cfg.gcp && Object.values(cfg.gcp).some((v) => v !== undefined)) {
    lines.push('', '[gcp]')
    const g = cfg.gcp
    if (g.project) lines.push(`project = ${JSON.stringify(g.project)}`)
    if (g.zone) lines.push(`zone = ${JSON.stringify(g.zone)}`)
    if (g.region) lines.push(`region = ${JSON.stringify(g.region)}`)
    if (g.machineFamily) lines.push(`machine_family = ${JSON.stringify(g.machineFamily)}`)
    if (g.spot !== undefined) lines.push(`spot = ${g.spot}`)
    if (g.iap !== undefined) lines.push(`iap = ${typeof g.iap === 'boolean' ? g.iap : JSON.stringify(g.iap)}`)
    if (g.noExternalIp !== undefined) lines.push(`no_external_ip = ${g.noExternalIp}`)
    if (g.network) lines.push(`network = ${JSON.stringify(g.network)}`)
    if (g.subnet) lines.push(`subnet = ${JSON.stringify(g.subnet)}`)
    if (g.serviceAccount) lines.push(`service_account = ${JSON.stringify(g.serviceAccount)}`)
    if (g.diskSizeGb !== undefined) lines.push(`disk_size_gb = ${g.diskSizeGb}`)
    if (g.diskType) lines.push(`disk_type = ${JSON.stringify(g.diskType)}`)
    if (g.imageFamily) lines.push(`image_family = ${JSON.stringify(g.imageFamily)}`)
    if (g.imageProject) lines.push(`image_project = ${JSON.stringify(g.imageProject)}`)
    if (g.autoStop) lines.push(`auto_stop = ${JSON.stringify(g.autoStop)}`)
    if (g.bucket) lines.push(`bucket = ${JSON.stringify(g.bucket)}`)
  }
  writeFileSync(f, lines.join('\n') + '\n')
  return f
}

export const gcloudBin = () => (process.env.GCLOUD_BIN ?? 'gcloud').split(' ')

export function gcloudConfigValue(key: string): string | undefined {
  try {
    const p = Bun.spawnSync([...gcloudBin(), 'config', 'get-value', key, '--quiet'], {
      stdout: 'pipe',
      stderr: 'pipe',
      env: process.env,
    })
    if (p.exitCode !== 0) return undefined
    const v = p.stdout.toString().trim()
    if (!v || v === '(unset)') return undefined
    return v
  } catch {
    return undefined
  }
}

export function hasBinary(cmd: string): boolean {
  const head = cmd.split(' ')[0]!
  if (head.includes('/')) return existsSync(head)
  return Bun.which(head) !== null
}

// Resolve GCP project dynamically (NEVER hardcoded):
//   1. explicit override (--gcp-project / --project)
//   2. SUPERCOMPUTER_GCP_PROJECT / GCP_PROJECT / GOOGLE_CLOUD_PROJECT env vars
//   3. repo supercomputer.toml [gcp] project
//   4. user config (~/.config/supercomputer/config.toml) [gcp] project
//   5. `gcloud config get-value project`
export function resolveGcpProject(o: {
  explicit?: string
  repoGcp?: GcpConfig
  userCfg?: UserConfig
  skipGcloud?: boolean
} = {}): string | undefined {
  const candidates = [
    o.explicit,
    process.env.SUPERCOMPUTER_GCP_PROJECT,
    process.env.GCP_PROJECT,
    process.env.GOOGLE_CLOUD_PROJECT,
    o.repoGcp?.project,
    o.userCfg?.gcp?.project,
  ]
  for (const c of candidates) {
    const trimmed = c?.trim()
    if (trimmed && trimmed !== '(unset)') return trimmed
  }
  if (o.skipGcloud) return undefined
  return gcloudConfigValue('project')
}

export function resolveGcpZone(o: {
  explicitZone?: string
  explicitRegion?: string
  repoGcp?: GcpConfig
  userCfg?: UserConfig
  skipGcloud?: boolean
} = {}): {zone: string; region: string} {
  const zone =
    o.explicitZone?.trim() ||
    process.env.SUPERCOMPUTER_GCP_ZONE?.trim() ||
    process.env.CLOUDSDK_COMPUTE_ZONE?.trim() ||
    o.repoGcp?.zone?.trim() ||
    o.userCfg?.gcp?.zone?.trim() ||
    (o.skipGcloud ? undefined : gcloudConfigValue('compute/zone'))
  const region =
    o.explicitRegion?.trim() ||
    process.env.SUPERCOMPUTER_GCP_REGION?.trim() ||
    process.env.CLOUDSDK_COMPUTE_REGION?.trim() ||
    o.repoGcp?.region?.trim() ||
    o.userCfg?.gcp?.region?.trim() ||
    (o.skipGcloud ? undefined : gcloudConfigValue('compute/region'))
  const finalZone = zone || (region ? `${region}-a` : 'us-central1-a')
  const finalRegion = region || finalZone.replace(/-[a-z]$/, '')
  return {zone: finalZone, region: finalRegion}
}

export function parseBoolEnv(v: string | undefined): boolean | undefined {
  if (v === undefined) return undefined
  const s = v.trim().toLowerCase()
  if (['1', 'true', 'yes', 'on'].includes(s)) return true
  if (['0', 'false', 'no', 'off'].includes(s)) return false
  return undefined
}

export function parseIapEnv(v: string | undefined): IapMode | undefined {
  if (v === undefined) return undefined
  const s = v.trim().toLowerCase()
  if (s === 'auto') return 'auto'
  return parseBoolEnv(s)
}

export function resolveGcpConfig(o: {
  cli?: Partial<GcpConfig>
  repoGcp?: GcpConfig
  userCfg?: UserConfig
  requireProject?: boolean
  skipGcloud?: boolean
} = {}): ResolvedGcpConfig {
  const userCfg = o.userCfg ?? readUserConfig()
  const project = resolveGcpProject({
    explicit: o.cli?.project,
    repoGcp: o.repoGcp,
    userCfg,
    skipGcloud: o.skipGcloud,
  })
  if (o.requireProject !== false && !project) {
    throw new Error(
      'no GCP project configured: set SUPERCOMPUTER_GCP_PROJECT (or GCP_PROJECT / GOOGLE_CLOUD_PROJECT), pass --gcp-project, run `gcloud config set project <PROJECT>`, or run `supercomputer setup`',
    )
  }
  const {zone, region} = resolveGcpZone({
    explicitZone: o.cli?.zone,
    explicitRegion: o.cli?.region,
    repoGcp: o.repoGcp,
    userCfg,
    skipGcloud: o.skipGcloud,
  })
  const noExternalIp =
    o.cli?.noExternalIp ??
    parseBoolEnv(process.env.SUPERCOMPUTER_GCP_NO_EXTERNAL_IP) ??
    o.repoGcp?.noExternalIp ??
    userCfg.gcp?.noExternalIp ??
    false
  const iap: IapMode =
    o.cli?.iap ??
    parseIapEnv(process.env.SUPERCOMPUTER_GCP_IAP) ??
    o.repoGcp?.iap ??
    userCfg.gcp?.iap ??
    (noExternalIp ? true : 'auto')
  const spot =
    o.cli?.spot ??
    parseBoolEnv(process.env.SUPERCOMPUTER_GCP_SPOT) ??
    o.repoGcp?.spot ??
    userCfg.gcp?.spot ??
    false
  const machineFamily =
    o.cli?.machineFamily ??
    process.env.SUPERCOMPUTER_GCP_MACHINE_FAMILY ??
    o.repoGcp?.machineFamily ??
    userCfg.gcp?.machineFamily ??
    'e2'
  const diskSizeGb =
    o.cli?.diskSizeGb ??
    (process.env.SUPERCOMPUTER_GCP_DISK_SIZE_GB ? Number(process.env.SUPERCOMPUTER_GCP_DISK_SIZE_GB) : undefined) ??
    o.repoGcp?.diskSizeGb ??
    userCfg.gcp?.diskSizeGb ??
    50
  const diskType =
    o.cli?.diskType ??
    process.env.SUPERCOMPUTER_GCP_DISK_TYPE ??
    o.repoGcp?.diskType ??
    userCfg.gcp?.diskType ??
    'pd-balanced'
  const imageFamily =
    o.cli?.imageFamily ??
    process.env.SUPERCOMPUTER_GCP_IMAGE_FAMILY ??
    o.repoGcp?.imageFamily ??
    userCfg.gcp?.imageFamily ??
    'ubuntu-2404-lts-amd64'
  const imageProject =
    o.cli?.imageProject ??
    process.env.SUPERCOMPUTER_GCP_IMAGE_PROJECT ??
    o.repoGcp?.imageProject ??
    userCfg.gcp?.imageProject ??
    'ubuntu-os-cloud'
  const autoStop =
    o.cli?.autoStop ??
    process.env.SUPERCOMPUTER_GCP_AUTO_STOP ??
    o.repoGcp?.autoStop ??
    userCfg.gcp?.autoStop ??
    '15m'
  const bucket =
    o.cli?.bucket ??
    process.env.SUPERCOMPUTER_GCP_BUCKET ??
    o.repoGcp?.bucket ??
    userCfg.gcp?.bucket
  const network = o.cli?.network ?? process.env.SUPERCOMPUTER_GCP_NETWORK ?? o.repoGcp?.network ?? userCfg.gcp?.network
  const subnet = o.cli?.subnet ?? process.env.SUPERCOMPUTER_GCP_SUBNET ?? o.repoGcp?.subnet ?? userCfg.gcp?.subnet
  const serviceAccount =
    o.cli?.serviceAccount ??
    process.env.SUPERCOMPUTER_GCP_SERVICE_ACCOUNT ??
    o.repoGcp?.serviceAccount ??
    userCfg.gcp?.serviceAccount

  return {
    project: project ?? '',
    zone,
    region,
    machineFamily,
    spot,
    iap,
    noExternalIp,
    network,
    subnet,
    serviceAccount,
    diskSizeGb,
    diskType,
    imageFamily,
    imageProject,
    autoStop,
    bucket: bucket ? normalizeBucket(bucket) : undefined,
  }
}

export function normalizeBucket(raw: string): string {
  return raw.trim().replace(/^gs:\/\//, '').replace(/\/+$/, '')
}

export function parseProviderName(raw: string): ProviderName {
  const v = raw.trim().toLowerCase()
  if (v === 'gcp' || v === 'gce' || v === 'google') return 'gcp'
  if (v === 'instabox' || v === 'ib') return 'instabox'
  throw new Error(`unknown provider ${JSON.stringify(raw)}: expected "gcp" or "instabox"`)
}

// Resolve the active compute provider:
//   1. Explicit CLI --provider
//   2. SUPERCOMPUTER_PROVIDER env var
//   3. Existing batch.json's recorded provider (when resuming a batch)
//   4. Repo supercomputer.toml `provider = "..."`
//   5. Explicit test/binary override: INSTABOX_BIN set without GCLOUD_BIN or explicit GCP env -> instabox
//   6. Explicit GCP CLI flags or GCLOUD_BIN / SUPERCOMPUTER_GCP_PROJECT -> gcp
//   7. Repo supercomputer.toml has [gcp] -> gcp
//   8. User config (~/.config/supercomputer/config.toml) `provider = "..."`
//   9. GCP/gcloud configured (project resolvable and gcloud present) -> gcp (primary default)
//  10. Instabox available (INSTABOX_API_KEY or `instabox` binary) -> instabox
//  11. Fallback -> gcp
export function resolveProvider(o: {
  cliProvider?: string
  cliGcp?: Partial<GcpConfig>
  batchProvider?: ProviderName
  repoProvider?: ProviderName
  repoHasGcp?: boolean
  userCfg?: UserConfig
  skipGcloud?: boolean
} = {}): ProviderName {
  if (o.cliProvider) return parseProviderName(o.cliProvider)
  if (process.env.SUPERCOMPUTER_PROVIDER) return parseProviderName(process.env.SUPERCOMPUTER_PROVIDER)
  if (o.batchProvider) return o.batchProvider
  if (o.repoProvider) return o.repoProvider

  const hasExplicitGcpSignal = Boolean(
    o.cliGcp?.project ||
      o.cliGcp?.zone ||
      o.cliGcp?.region ||
      o.cliGcp?.spot ||
      o.cliGcp?.bucket ||
      process.env.GCLOUD_BIN ||
      process.env.SUPERCOMPUTER_GCP_PROJECT,
  )
  if (process.env.INSTABOX_BIN && !hasExplicitGcpSignal) return 'instabox'
  if (hasExplicitGcpSignal) return 'gcp'
  if (o.repoHasGcp) return 'gcp'

  const userCfg = o.userCfg ?? readUserConfig()
  if (userCfg.provider) return userCfg.provider

  const gcpProject = resolveGcpProject({userCfg, skipGcloud: o.skipGcloud})
  if (gcpProject && hasBinary(process.env.GCLOUD_BIN ?? 'gcloud')) return 'gcp'

  if (process.env.INSTABOX_API_KEY || hasBinary(process.env.INSTABOX_BIN ?? 'instabox')) return 'instabox'
  return 'gcp'
}
