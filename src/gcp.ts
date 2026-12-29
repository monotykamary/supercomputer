// Native Google Cloud Compute Engine provider ('gcp'):
// - VM lifecycle (create, list, get, start/resume, stop/suspend, delete) via `gcloud compute`
// - Clear GCE labels (managed-by=supercomputer, sc=1, sc-owner, sc-pool, sc-image, sc-auto-stop, sc-ttl, sc-delete-at)
// - Dual billing-leak protection: in-VM idle auto-stop watchdog + GCE server-side --max-run-duration DELETE backstop
//   + --boot-disk-auto-delete (zero orphan disks) + local/background reaper (src/reaper.ts)
// - Reliable SSH / IAP transport (base64-framed commands + exit sentinel, retry with exponential backoff, auto-IAP)
// - Frictionless zero-setup file sync via `gcloud compute scp`, with optional GCS bucket acceleration (`--gcs-bucket`)
// - Custom GCE image building (`saveImage`), streaming logs (`streamExec`), port forwarding (`portForward`), and `doctor`

import {existsSync, mkdtempSync, rmSync, writeFileSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {basename, dirname, join} from 'node:path'
import {type GcpConfig, gcloudBin, hasBinary, resolveGcpConfig, type ResolvedGcpConfig} from './config.ts'
import type {Size} from './jobs.ts'
import {
  type Box,
  type ComputeProvider,
  type CreateOptions,
  type DoctorCheck,
  type DoctorReport,
  type Exec,
  type GpuBox,
  ProviderError,
  type Snapshot,
} from './provider.ts'

export const DEFAULT_DELETE_AFTER = '24h'

const q = (s: string) => `'${s.replaceAll("'", `'\\''`)}'`

export function parseDurationSeconds(s: string | undefined, fallback: number): number {
  if (!s) return fallback
  const trimmed = s.trim()
  if (trimmed === '0' || trimmed === '0s' || trimmed === '0m' || trimmed === '0h') return 0
  const m = /^(\d+)(s|m|h|d)?$/.exec(trimmed)
  if (!m) return fallback
  const mult = {s: 1, m: 60, h: 3600, d: 86400}[(m[2] ?? 's') as 's' | 'm' | 'h' | 'd']
  return Number(m[1]) * mult
}

// GCE label values: lowercase letters, digits, underscores, hyphens; max 63 chars.
export function sanitizeGceLabel(v: string): string {
  return v
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, '_')
    .slice(0, 63)
}

// GCE resource names: [a-z]([-a-z0-9]{0,61}[a-z0-9])?
export function sanitizeGceName(name: string): string {
  let s = name
    .toLowerCase()
    .replace(/[^a-z0-9-]/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-+/, '')
    .slice(0, 63)
    .replace(/-+$/, '')
  if (!s || !/^[a-z]/.test(s)) s = `sc-${s || 'vm'}`.slice(0, 63).replace(/-+$/, '')
  return s
}

// Map supercomputer sizes to sensible GCE machine types.
// Default family 'e2': e2-standard-2 (2 vCPU, 8 GiB) .. e2-standard-32 (32 vCPU, 128 GiB).
// Families starting at 4 vCPUs (c2, c3, c3d, c4) bump 2-vCPU requests to 4 vCPUs or use e2-standard-2.
const MIN_VCPUS_BY_FAMILY: Record<string, number> = {
  e2: 2,
  n2: 2,
  n2d: 2,
  n1: 1,
  t2d: 1,
  c2: 4,
  c2d: 2,
  c3: 4,
  c3d: 4,
  c4: 4,
}

export function gcpMachineType(size: Size, family = 'e2'): string {
  const fam = family.trim().toLowerCase() || 'e2'
  const minV = MIN_VCPUS_BY_FAMILY[fam] ?? 2
  const tiers = [2, 4, 8, 16, 32, 64]
  const vcpus = tiers.find((t) => t >= Math.max(size.vcpus, minV)) ?? 64
  const stdMemMiB = vcpus * 4096
  if (size.memMiB <= stdMemMiB) return `${fam}-standard-${vcpus}`
  if (size.memMiB <= vcpus * 8192) return `${fam}-highmem-${vcpus}`
  return `${fam}-custom-${vcpus}-${Math.ceil(size.memMiB / 256) * 256}`
}

export function parseGceMachineType(machineTypeUrl: string | undefined): Size | undefined {
  if (!machineTypeUrl) return undefined
  const mt = machineTypeUrl.split('/').pop() ?? ''
  if (mt === 'e2-medium') return {vcpus: 2, memMiB: 4096}
  if (mt === 'e2-small') return {vcpus: 2, memMiB: 2048}
  if (mt === 'e2-micro') return {vcpus: 2, memMiB: 1024}
  const std = /^[a-z0-9]+-standard-(\d+)$/.exec(mt)
  if (std) {
    const v = Number(std[1])
    return {vcpus: v, memMiB: v * 4096}
  }
  const hm = /^[a-z0-9]+-highmem-(\d+)$/.exec(mt)
  if (hm) {
    const v = Number(hm[1])
    return {vcpus: v, memMiB: v * 8192}
  }
  const hc = /^[a-z0-9]+-highcpu-(\d+)$/.exec(mt)
  if (hc) {
    const v = Number(hc[1])
    return {vcpus: v, memMiB: v * 1024}
  }
  const cust = /custom-(\d+)-(\d+)/.exec(mt)
  if (cust) return {vcpus: Number(cust[1]), memMiB: Number(cust[2])}
  const g2 = /^g2-standard-(\d+)$/.exec(mt)
  if (g2) {
    const v = Number(g2[1])
    return {vcpus: v, memMiB: v * 4096}
  }
  const a2 = /^a2-(high|ultra)gpu-(\d+)g$/.exec(mt)
  if (a2) {
    const n = Number(a2[2])
    return a2[1] === 'ultra' ? {vcpus: 12 * n, memMiB: 174080 * n} : {vcpus: 12 * n, memMiB: 87040 * n}
  }
  const a3 = /^a3-highgpu-(\d+)g$/.exec(mt)
  if (a3) {
    const n = Number(a3[1])
    return {vcpus: 26 * n, memMiB: 239616 * n}
  }
  return undefined
}

export type GcpGpuSpec = GpuBox & {
  machineType: string
  accelerator?: string // passed to --accelerator for N1-based GPUs (T4); built into G2/A2/A3 machine types
  diskSizeGb: number
}

const GPU_TABLE: Record<string, Record<number, Omit<GcpGpuSpec, 'template'>>> = {
  t4: {
    1: {machineType: 'n1-standard-4', accelerator: 'type=nvidia-tesla-t4,count=1', vcpus: 4, memMiB: 15360, diskSizeGb: 100},
    2: {machineType: 'n1-standard-8', accelerator: 'type=nvidia-tesla-t4,count=2', vcpus: 8, memMiB: 30720, diskSizeGb: 150},
    4: {machineType: 'n1-standard-16', accelerator: 'type=nvidia-tesla-t4,count=4', vcpus: 16, memMiB: 61440, diskSizeGb: 200},
  },
  l4: {
    1: {machineType: 'g2-standard-4', vcpus: 4, memMiB: 16384, diskSizeGb: 100},
    2: {machineType: 'g2-standard-24', vcpus: 24, memMiB: 98304, diskSizeGb: 150},
    4: {machineType: 'g2-standard-48', vcpus: 48, memMiB: 196608, diskSizeGb: 200},
    8: {machineType: 'g2-standard-96', vcpus: 96, memMiB: 393216, diskSizeGb: 300},
  },
  a100: {
    1: {machineType: 'a2-highgpu-1g', vcpus: 12, memMiB: 87040, diskSizeGb: 200},
    2: {machineType: 'a2-highgpu-2g', vcpus: 24, memMiB: 174080, diskSizeGb: 200},
    4: {machineType: 'a2-highgpu-4g', vcpus: 48, memMiB: 348160, diskSizeGb: 300},
    8: {machineType: 'a2-highgpu-8g', vcpus: 96, memMiB: 696320, diskSizeGb: 400},
  },
  'a100-80gb': {
    1: {machineType: 'a2-ultragpu-1g', vcpus: 12, memMiB: 174080, diskSizeGb: 200},
    2: {machineType: 'a2-ultragpu-2g', vcpus: 24, memMiB: 348160, diskSizeGb: 200},
    4: {machineType: 'a2-ultragpu-4g', vcpus: 48, memMiB: 696320, diskSizeGb: 300},
    8: {machineType: 'a2-ultragpu-8g', vcpus: 96, memMiB: 1392640, diskSizeGb: 400},
  },
  h100: {
    1: {machineType: 'a3-highgpu-1g', vcpus: 26, memMiB: 239616, diskSizeGb: 200},
    2: {machineType: 'a3-highgpu-2g', vcpus: 52, memMiB: 479232, diskSizeGb: 300},
    4: {machineType: 'a3-highgpu-4g', vcpus: 104, memMiB: 958464, diskSizeGb: 400},
    8: {machineType: 'a3-highgpu-8g', vcpus: 208, memMiB: 1916928, diskSizeGb: 500},
  },
}

export function gcpGpuSpec(gpu: string): GcpGpuSpec {
  const [rawType, rawCount] = gpu.trim().toLowerCase().split(':')
  const type = rawType ?? ''
  const count = Number(rawCount ?? 1)
  const byCount = GPU_TABLE[type]
  if (!byCount) {
    throw new Error(`${gpu}: gcp provider supports GPUs: ${Object.keys(GPU_TABLE).join(', ')}`)
  }
  const spec = byCount[count]
  if (!spec) {
    throw new Error(`${gpu}: gcp makes ${type} VMs with ${Object.keys(byCount).join(', ')} GPUs`)
  }
  return {template: `gcp-gpu-${type}`, ...spec}
}

// Startup script installed on every GCE VM: runs a lightweight idle auto-stop watchdog that powers the VM off
// cleanly (stopping compute billing) once no supercomputer jobs and no SSH sessions are active for `autoStopSec`,
// and also enforces the hard TTL deadline.
export function buildIdleWatchdogScript(autoStopSec: number, deleteAtEpoch: number, extraSetup?: string): string {
  const lines = [
    '#!/usr/bin/env bash',
    'set -u',
    'cat > /usr/local/bin/sc-idle-watchdog.sh <<\'SC_WATCHDOG_EOF\'',
    '#!/usr/bin/env bash',
    `AUTO_STOP_S=${Math.max(0, Math.floor(autoStopSec))}`,
    `DELETE_AT_EPOCH=${Math.max(0, Math.floor(deleteAtEpoch))}`,
    'IDLE_S=0',
    'STEP=30',
    'while true; do',
    '  sleep "$STEP"',
    '  NOW=$(date +%s)',
    '  if [ "$DELETE_AT_EPOCH" -gt 0 ] && [ "$NOW" -ge "$DELETE_AT_EPOCH" ]; then',
    '    logger -t sc-watchdog "hard TTL reached; powering off"',
    '    /sbin/poweroff || poweroff',
    '    exit 0',
    '  fi',
    '  if [ "$AUTO_STOP_S" -le 0 ]; then continue; fi',
    '  BUSY=0',
    '  if [ -f /tmp/sc-image-build.lock ]; then BUSY=1; fi',
    '  if [ "$BUSY" -eq 0 ]; then',
    '    for pf in /home/*/sc/run/*/*/pid /root/sc/run/*/*/pid; do',
    '      [ -f "$pf" ] || continue',
    '      p=$(cat "$pf" 2>/dev/null || true)',
    '      if [ -n "$p" ] && kill -0 "$p" 2>/dev/null; then BUSY=1; break; fi',
    '    done',
    '  fi',
    '  if [ "$BUSY" -eq 0 ] && pgrep -f "sshd:.*@" >/dev/null 2>&1; then BUSY=1; fi',
    '  if [ "$BUSY" -eq 1 ]; then',
    '    IDLE_S=0',
    '  else',
    '    IDLE_S=$((IDLE_S + STEP))',
    '    if [ "$IDLE_S" -ge "$AUTO_STOP_S" ]; then',
    '      logger -t sc-watchdog "idle for ${IDLE_S}s (>= ${AUTO_STOP_S}s); powering off"',
    '      /sbin/poweroff || poweroff',
    '      exit 0',
    '    fi',
    '  fi',
    'done',
    'SC_WATCHDOG_EOF',
    'chmod +x /usr/local/bin/sc-idle-watchdog.sh',
    'if ! pgrep -f /usr/local/bin/sc-idle-watchdog.sh >/dev/null 2>&1; then',
    '  nohup /usr/local/bin/sc-idle-watchdog.sh >/var/log/sc-idle-watchdog.log 2>&1 < /dev/null &',
    'fi',
  ]
  if (extraSetup) {
    lines.push('', '# Additional setup script', extraSetup)
  }
  return lines.join('\n') + '\n'
}

type Result = {stdout: string; stderr: string; code: number}

async function runGcloudOnce(args: string[], stdin: Blob | string | undefined, deadlineMs: number): Promise<Result> {
  const p = Bun.spawn([...gcloudBin(), ...args], {
    stdin: stdin === undefined ? 'ignore' : typeof stdin === 'string' ? new Blob([stdin]) : stdin,
    stdout: 'pipe',
    stderr: 'pipe',
    env: {...process.env, CLOUDSDK_CORE_DISABLE_PROMPTS: '1'},
  })
  let stalled = false
  const t = setTimeout(() => {
    stalled = true
    p.kill('SIGKILL')
  }, deadlineMs)
  try {
    const [stdout, stderr, code] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text(), p.exited])
    if (stalled) {
      return {stdout: '', stderr: `${stderr}\ngcloud ${args.slice(0, 3).join(' ')} stalled: no answer in ${Math.round(deadlineMs / 1000)} s, killed`, code: 124}
    }
    return {stdout, stderr, code}
  } finally {
    clearTimeout(t)
  }
}

const said = (r: Result) => `${r.stderr}\n${r.stdout}`

export const gcpRateLimited = (r: Result) =>
  r.code !== 0 &&
  /RATE_LIMIT_EXCEEDED|rateLimitExceeded|RESOURCE_EXHAUSTED|too many requests|\b429\b|quota exceeded.*per minute/i.test(said(r))

export const gcpTransportFailure = (r: Result) =>
  r.code !== 0 &&
  /Connection (refused|reset|closed|timed out)|Operation timed out|timed out|deadline exceeded|i\/o timeout|reset by peer|broken pipe|\bEOF\b|stalled|\b50[0234]\b|bad gateway|service unavailable|gateway time-?out|Temporary failure in name resolution|no such host|network is unreachable|kex_exchange_identification|banner exchange|Permission denied \(publickey\)|ERROR: \(gcloud\.compute\.(ssh|scp)\)|Failed to connect to|WebSocket|IAP|Tunnel/i.test(
    said(r),
  )

export const gcpNotFound = (stderr: string) =>
  /was not found|NOT_FOUND|\b404\b|Could not fetch resource.*not found|does not exist/i.test(stderr)

export const gcpAlreadyExists = (stderr: string) => /already exists|ALREADY_EXISTS|\b409\b/i.test(stderr)

function deadlineOf(kind: string, execTimeoutS = 120): number {
  const override = Number(process.env.SC_DEADLINE_MS ?? 0)
  if (override > 0) return override
  if (kind === 'ssh') return (execTimeoutS + 120) * 1000
  if (kind === 'scp' || kind === 'storage') return Number(process.env.SC_TRANSFER_DEADLINE_S ?? 900) * 1000
  if (kind === 'create') return 600_000
  return 180_000
}

type GceInstance = {
  id?: string
  name: string
  status?: string
  zone?: string
  machineType?: string
  creationTimestamp?: string
  lastStartTimestamp?: string
  lastStopTimestamp?: string
  labels?: Record<string, string>
  metadata?: {items?: {key: string; value?: string}[]}
  scheduling?: {provisioningModel?: string; maxRunDuration?: {seconds?: string}; terminationTime?: string}
  networkInterfaces?: {networkIP?: string; accessConfigs?: {natIP?: string}[]}[]
}

function mapGceState(status: string | undefined): string {
  switch ((status ?? '').toUpperCase()) {
    case 'RUNNING':
      return 'running'
    case 'PROVISIONING':
    case 'STAGING':
    case 'REPAIRING':
      return 'starting'
    case 'STOPPING':
    case 'SUSPENDING':
      return 'suspending'
    case 'TERMINATED':
    case 'SUSPENDED':
      return 'suspended'
    default:
      return (status ?? 'unknown').toLowerCase()
  }
}

function metaMap(inst: GceInstance): Record<string, string> {
  const out: Record<string, string> = {}
  for (const item of inst.metadata?.items ?? []) {
    if (item.value !== undefined) out[item.key] = item.value
  }
  return out
}

export function gceInstanceToBox(inst: GceInstance): Box {
  const labels = inst.labels ?? {}
  const md = metaMap(inst)
  const parsed = parseGceMachineType(inst.machineType)
  const vcpus = Number(md['sc-vcpus'] ?? labels['sc-vcpus']) || parsed?.vcpus
  const memMiB = Number(md['sc-mem-mib'] ?? labels['sc-mem-mib']) || parsed?.memMiB
  const zone = inst.zone?.split('/').pop()
  const machineType = inst.machineType?.split('/').pop()
  const externalIp = inst.networkInterfaces?.[0]?.accessConfigs?.[0]?.natIP
  const internalIp = inst.networkInterfaces?.[0]?.networkIP
  const state = mapGceState(inst.status)

  // Reconstruct canonical supercomputer metadata keys from GCE metadata + labels.
  const metadata: Record<string, string> = {}
  if (labels.sc || labels['managed-by'] === 'supercomputer') metadata.sc = '1'
  const scOwner = md['sc-owner'] ?? labels['sc-owner']
  if (scOwner) metadata.sc_owner = scOwner
  const scImage = md['sc-image'] ?? labels['sc-image']
  if (scImage) metadata.sc_image = scImage
  const scBatch = md['sc-batch'] ?? labels['sc-batch']
  if (scBatch) metadata.sc_batch = scBatch
  const scPool = md['sc-pool'] ?? labels['sc-pool']
  if (scPool) metadata.sc_pool = scPool
  if (labels['managed-by']) metadata.managed_by = labels['managed-by']

  let deleteAt: string | null = md['sc-delete-at'] ?? inst.scheduling?.terminationTime ?? null
  if (!deleteAt && labels['sc-delete-at'] && /^\d+$/.test(labels['sc-delete-at'])) {
    deleteAt = new Date(Number(labels['sc-delete-at']) * 1000).toISOString()
  }
  const stoppedAt = state === 'suspended' ? (inst.lastStopTimestamp ?? inst.creationTimestamp ?? null) : null

  return {
    // Use GCE instance name as canonical id (unique per zone, accepted by all gcloud compute commands).
    id: inst.name,
    name: inst.name,
    state,
    vcpus,
    memMiB,
    metadata,
    createdAt: inst.creationTimestamp,
    updatedAt: inst.lastStopTimestamp ?? inst.lastStartTimestamp ?? inst.creationTimestamp,
    autoSuspendedAt: stoppedAt,
    deleteAt,
    provider: 'gcp',
    zone,
    machineType,
    externalIp,
    internalIp,
    spot: inst.scheduling?.provisioningModel === 'SPOT',
  }
}

export class GcpProvider implements ComputeProvider {
  readonly name = 'gcp' as const
  readonly defaultDeleteAfter = DEFAULT_DELETE_AFTER
  readonly cfg: ResolvedGcpConfig
  private readonly zoneCache = new Map<string, string>()
  private readonly iapCache = new Map<string, boolean>()

  constructor(cfg: ResolvedGcpConfig) {
    this.cfg = cfg
  }

  describe(): string {
    const parts = [`project=${this.cfg.project || '(unset)'}`, `zone=${this.cfg.zone}`]
    if (this.cfg.spot) parts.push('spot')
    if (this.cfg.iap === true) parts.push('iap')
    if (this.cfg.bucket) parts.push(`gcs=gs://${this.cfg.bucket}`)
    return `gcp (${parts.join(', ')})`
  }

  private zoneFor(box: string): string {
    return this.zoneCache.get(box) ?? this.cfg.zone
  }

  private rememberBox(b: Box) {
    if (b.zone) this.zoneCache.set(b.name, b.zone)
    if (this.cfg.iap === true || this.cfg.noExternalIp) this.iapCache.set(b.name, true)
    else if (this.cfg.iap === false) this.iapCache.set(b.name, false)
    else if (!b.externalIp && b.internalIp) this.iapCache.set(b.name, true)
  }

  private useIap(box: string): boolean {
    if (this.cfg.iap === true || this.cfg.noExternalIp) return true
    if (this.cfg.iap === false) return false
    return this.iapCache.get(box) ?? false
  }

  private sshCommonArgs(box: string, forceIap?: boolean): string[] {
    const iap = forceIap ?? this.useIap(box)
    const args = ['--project', this.cfg.project, '--zone', this.zoneFor(box), '--quiet']
    if (iap) args.push('--tunnel-through-iap')
    args.push(
      '--ssh-flag=-T',
      '--ssh-flag=-o',
      '--ssh-flag=BatchMode=yes',
      '--ssh-flag=-o',
      '--ssh-flag=ConnectTimeout=20',
      '--ssh-flag=-o',
      '--ssh-flag=ServerAliveInterval=15',
      '--ssh-flag=-o',
      '--ssh-flag=ServerAliveCountMax=3',
      '--ssh-flag=-o',
      '--ssh-flag=StrictHostKeyChecking=no',
      '--ssh-flag=-o',
      '--ssh-flag=UserKnownHostsFile=/dev/null',
      '--ssh-flag=-o',
      '--ssh-flag=LogLevel=ERROR',
    )
    return args
  }

  private async call(
    args: string[],
    o: {stdin?: Blob | string; retryTransport?: boolean; kind?: string; execTimeoutS?: number; deadlineMs?: number} = {},
  ): Promise<Result> {
    const base = Number(process.env.SC_REFUSAL_BACKOFF_MS ?? 2000)
    const budget = Number(process.env.SC_RETRY_BUDGET_MS ?? 300_000)
    const deadline = o.deadlineMs ?? deadlineOf(o.kind ?? args[1] ?? 'api', o.execTimeoutS)
    for (let attempt = 0, waited = 0; ; attempt++) {
      const r = await runGcloudOnce(args, o.stdin, deadline)
      const retryable = gcpRateLimited(r) || (o.retryTransport && gcpTransportFailure(r))
      if (!retryable || waited >= budget) return r
      const wait = Math.min(base * 2 ** attempt, 30_000) * (0.75 + Math.random() / 2)
      await Bun.sleep(wait)
      waited += wait
    }
  }

  private async ok(args: string[], o: {stdin?: Blob | string; retryTransport?: boolean; kind?: string} = {}): Promise<string> {
    const r = await this.call(args, {retryTransport: o.retryTransport ?? true, stdin: o.stdin, kind: o.kind})
    if (r.code !== 0) {
      const msg = r.stderr || r.stdout
      throw new ProviderError('gcp', args, r.code, msg, gcpTransportFailure(r), gcpNotFound(msg))
    }
    return r.stdout
  }

  private async waitForSsh(box: string, maxWaitMs = Number(process.env.SC_SSH_READY_MS ?? 180_000)): Promise<void> {
    const step = Number(process.env.SC_SSH_POLL_MS ?? 3000)
    const deadline = Date.now() + maxWaitMs
    let lastErr: unknown
    while (Date.now() < deadline) {
      try {
        const r = await this.execOnce(box, 'mkdir -p ~/sc/trees ~/sc/run && true', {timeout: 25})
        if (r.exitCode === 0) return
      } catch (e) {
        lastErr = e
        // In auto-IAP mode, if direct SSH is failing, try tunneling through IAP as a fallback.
        if (this.cfg.iap === 'auto' && !this.useIap(box)) {
          try {
            const r2 = await this.execOnce(box, 'mkdir -p ~/sc/trees ~/sc/run && true', {timeout: 25, forceIap: true})
            if (r2.exitCode === 0) {
              this.iapCache.set(box, true)
              return
            }
          } catch {}
        }
      }
      await Bun.sleep(step)
    }
    throw lastErr instanceof Error ? lastErr : new Error(`gcp VM ${box}: SSH did not become ready within ${Math.round(maxWaitMs / 1000)}s`)
  }

  async create(o: CreateOptions): Promise<Box> {
    const name = sanitizeGceName(o.name)
    const gpuSpec = o.gpu ? gcpGpuSpec(o.gpu) : undefined
    const machineType = gpuSpec ? gpuSpec.machineType : gcpMachineType({vcpus: o.vcpus, memMiB: o.memMiB}, this.cfg.machineFamily)
    const diskSizeGb = Math.max(this.cfg.diskSizeGb, gpuSpec?.diskSizeGb ?? 50)
    const deleteAfterS = parseDurationSeconds(o.deleteAfter ?? this.defaultDeleteAfter, 24 * 3600)
    const deleteAtMs = Date.now() + deleteAfterS * 1000
    const deleteAtIso = new Date(deleteAtMs).toISOString()
    const deleteAtEpoch = Math.floor(deleteAtMs / 1000)
    const autoStopS = parseDurationSeconds(o.autoSuspend ?? this.cfg.autoStop, 15 * 60)
    const pool = o.pool ?? (o.gpu ? 'gpu' : o.meta.sc_batch ? 'peer' : o.meta.sc_build ? 'image-build' : 'warm')
    const isSpot = o.spot ?? this.cfg.spot

    const labels: Record<string, string> = {
      'managed-by': 'supercomputer',
      sc: '1',
      'sc-pool': sanitizeGceLabel(pool),
      'sc-vcpus': String(o.vcpus),
      'sc-mem-mib': String(o.memMiB),
      'sc-ttl': String(deleteAfterS),
      'sc-delete-at': String(deleteAtEpoch),
      'sc-auto-stop': String(Math.round(autoStopS / 60)),
    }
    if (o.meta.sc_owner) labels['sc-owner'] = sanitizeGceLabel(o.meta.sc_owner)
    if (o.meta.sc_image) labels['sc-image'] = sanitizeGceLabel(o.meta.sc_image)
    if (o.meta.sc_batch) labels['sc-batch'] = sanitizeGceLabel(o.meta.sc_batch)
    if (o.meta.sc_build) labels['sc-build'] = sanitizeGceLabel(o.meta.sc_build)

    const metadataPairs: string[] = [
      `sc-vcpus=${o.vcpus}`,
      `sc-mem-mib=${o.memMiB}`,
      `sc-pool=${pool}`,
      `sc-delete-at=${deleteAtIso}`,
      `sc-auto-stop-s=${autoStopS}`,
    ]
    if (o.meta.sc_owner) metadataPairs.push(`sc-owner=${o.meta.sc_owner}`)
    if (o.meta.sc_image) metadataPairs.push(`sc-image=${o.meta.sc_image}`)
    if (o.meta.sc_batch) metadataPairs.push(`sc-batch=${o.meta.sc_batch}`)

    const extraSetup = o.setupFile && existsSync(o.setupFile) ? await Bun.file(o.setupFile).text() : undefined
    const startupDir = mkdtempSync(join(tmpdir(), 'sc-gcp-startup-'))
    const startupFile = join(startupDir, 'startup.sh')
    writeFileSync(startupFile, buildIdleWatchdogScript(autoStopS, deleteAtEpoch, extraSetup))

    const args = [
      'compute',
      'instances',
      'create',
      name,
      '--project',
      this.cfg.project,
      '--zone',
      this.cfg.zone,
      '--machine-type',
      machineType,
      '--boot-disk-size',
      `${diskSizeGb}GB`,
      '--boot-disk-type',
      this.cfg.diskType,
      '--boot-disk-auto-delete',
      '--labels',
      Object.entries(labels)
        .map(([k, v]) => `${k}=${v}`)
        .join(','),
      '--metadata',
      metadataPairs.join(','),
      '--metadata-from-file',
      `startup-script=${startupFile}`,
      '--format',
      'json',
      '--quiet',
    ]

    if (o.snapshot) {
      args.push('--image', o.snapshot, '--image-project', this.cfg.project)
    } else {
      const fam = o.template && o.template !== 'universal' && !o.template.startsWith('gcp-gpu-') ? o.template : this.cfg.imageFamily
      args.push('--image-family', fam, '--image-project', this.cfg.imageProject)
    }

    if (gpuSpec?.accelerator) {
      args.push('--accelerator', gpuSpec.accelerator)
    }
    if (gpuSpec) {
      args.push('--maintenance-policy', 'TERMINATE')
    }
    if (isSpot) {
      args.push('--provisioning-model', 'SPOT')
    }
    if (deleteAfterS > 0) {
      args.push('--max-run-duration', `${deleteAfterS}s`, '--instance-termination-action', 'DELETE')
    }
    if (this.cfg.noExternalIp) {
      args.push('--no-address')
    }
    if (this.cfg.network) {
      args.push('--network', this.cfg.network)
    }
    if (this.cfg.subnet) {
      args.push('--subnet', this.cfg.subnet)
    }
    if (this.cfg.serviceAccount) {
      args.push('--service-account', this.cfg.serviceAccount)
    }
    if (this.cfg.bucket) {
      args.push('--scopes', 'cloud-platform')
    }

    try {
      const r = await this.call(args, {retryTransport: true, kind: 'create'})
      let box: Box | undefined
      if (r.code === 0) {
        const parsed = JSON.parse(r.stdout) as GceInstance | GceInstance[]
        const inst = Array.isArray(parsed) ? parsed[0]! : parsed
        box = gceInstanceToBox(inst)
      } else if (gcpTransportFailure(r) || gcpAlreadyExists(r.stderr || r.stdout)) {
        // Reconcile: check if our VM was created before the error; never touch another owner's VM.
        const existing = await this.get(name).catch(() => undefined)
        const sameOwner = !o.meta.sc_owner || existing?.metadata?.sc_owner === o.meta.sc_owner
        if (existing && sameOwner && (existing.state === 'running' || existing.state === 'starting')) {
          box = existing
        }
      }
      if (!box) {
        const msg = r.stderr || r.stdout
        throw new ProviderError('gcp', args, r.code, msg, gcpTransportFailure(r), gcpNotFound(msg))
      }
      this.rememberBox(box)
      await this.waitForSsh(box.id)
      return box
    } finally {
      rmSync(startupDir, {recursive: true, force: true})
    }
  }

  async list(meta: Record<string, string>): Promise<Box[]> {
    const filters: string[] = ['labels.managed-by=supercomputer']
    for (const [k, v] of Object.entries(meta)) {
      const labelKey = k === 'sc' ? 'sc' : k.replaceAll('_', '-')
      filters.push(`labels.${labelKey}=${sanitizeGceLabel(v)}`)
    }
    const args = [
      'compute',
      'instances',
      'list',
      '--project',
      this.cfg.project,
      '--filter',
      filters.join(' AND '),
      '--format',
      'json',
      '--quiet',
    ]
    const raw = await this.ok(args, {kind: 'list'})
    const list = (JSON.parse(raw || '[]') as GceInstance[]).map(gceInstanceToBox)
    for (const b of list) this.rememberBox(b)
    // Filter precisely on full metadata values (since labels are lowercased/truncated to 63 chars).
    return list.filter((b) =>
      Object.entries(meta).every(([k, v]) => b.metadata?.[k] === v || b.metadata?.[k] === sanitizeGceLabel(v)),
    )
  }

  async get(box: string): Promise<Box> {
    const args = [
      'compute',
      'instances',
      'describe',
      box,
      '--project',
      this.cfg.project,
      '--zone',
      this.zoneFor(box),
      '--format',
      'json',
      '--quiet',
    ]
    const raw = await this.ok(args, {kind: 'describe'})
    const b = gceInstanceToBox(JSON.parse(raw) as GceInstance)
    this.rememberBox(b)
    return b
  }

  private async execOnce(
    box: string,
    script: string,
    o: {stdin?: Blob | string; timeout?: number; forceIap?: boolean} = {},
  ): Promise<Exec> {
    const timeout = o.timeout ?? 120
    const tok = crypto.randomUUID().replaceAll('-', '').slice(0, 12)
    const b64 = Buffer.from(script, 'utf8').toString('base64')
    // Base64 framing guarantees arbitrary bash scripts execute verbatim while preserving stdin for the command.
    const remoteCmd = `bash -c "$(printf %s ${b64} | (base64 -d 2>/dev/null || base64 -D))"; __sc_rc=$?; printf '\\n__SC_EXIT_${tok}=%d\\n' "$__sc_rc" >&2`
    const args = ['compute', 'ssh', box, ...this.sshCommonArgs(box, o.forceIap), '--command', remoteCmd]
    const r = await runGcloudOnce(args, o.stdin, deadlineOf('ssh', timeout))
    const re = new RegExp(`(?:^|\\r?\\n)__SC_EXIT_${tok}=(\\d+)\\r?\\n?$`)
    const m = re.exec(r.stderr)
    if (m) {
      const stderr = r.stderr.slice(0, m.index)
      return {stdout: r.stdout, stderr, exitCode: Number(m[1])}
    }
    const msg = r.stderr || r.stdout
    throw new ProviderError('gcp', args, r.code, msg, true, gcpNotFound(msg))
  }

  async exec(box: string, script: string, o: {stdin?: Blob | string; timeout?: number; idempotent?: boolean} = {}): Promise<Exec> {
    const base = Number(process.env.SC_REFUSAL_BACKOFF_MS ?? 2000)
    const budget = Number(process.env.SC_RETRY_BUDGET_MS ?? 300_000)
    for (let attempt = 0, waited = 0; ; attempt++) {
      try {
        return await this.execOnce(box, script, o)
      } catch (e) {
        const retryable = e instanceof ProviderError && !e.notFound && (o.idempotent || gcpRateLimited({stdout: '', stderr: e.stderr, code: e.code}))
        if (!retryable || waited >= budget) throw e
        const wait = Math.min(base * 2 ** attempt, 30_000) * (0.75 + Math.random() / 2)
        await Bun.sleep(wait)
        waited += wait
      }
    }
  }

  private async tryPushViaGcs(box: string, local: string, remote: string): Promise<boolean> {
    if (!this.cfg.bucket) return false
    const treeMatch = /(?:^|\/)sc\/trees\/([A-Za-z0-9._-]+\.tgz)$/.exec(remote)
    const isTree = Boolean(treeMatch)
    const objUri = isTree
      ? `gs://${this.cfg.bucket}/sc/trees/${treeMatch![1]}`
      : `gs://${this.cfg.bucket}/sc/stage/${box}/${crypto.randomUUID().slice(0, 8)}-${basename(local)}`
    try {
      let exists = false
      if (isTree) {
        const chk = await runGcloudOnce(['storage', 'ls', objUri, '--project', this.cfg.project, '--quiet'], undefined, 30_000)
        exists = chk.code === 0
      }
      if (!exists) {
        await this.ok(['storage', 'cp', local, objUri, '--project', this.cfg.project, '--quiet'], {kind: 'storage'})
      }
      const parent = dirname(remote)
      const dl = await this.exec(
        box,
        `mkdir -p ${q(parent)} && (gcloud storage cp ${q(objUri)} ${q(remote)} --quiet 2>/dev/null || gsutil -q cp ${q(objUri)} ${q(remote)})`,
        {timeout: 300, idempotent: true},
      )
      if (!isTree) {
        await runGcloudOnce(['storage', 'rm', objUri, '--project', this.cfg.project, '--quiet'], undefined, 30_000).catch(() => undefined)
      }
      return dl.exitCode === 0
    } catch {
      return false
    }
  }

  async push(box: string, local: string, remote: string): Promise<void> {
    const dest = this.remotePath(remote)
    if (await this.tryPushViaGcs(box, local, dest)) return
    const iap = this.useIap(box)
    const args = [
      'compute',
      'scp',
      '--project',
      this.cfg.project,
      '--zone',
      this.zoneFor(box),
      '--quiet',
      '--compress',
      ...(iap ? ['--tunnel-through-iap'] : []),
      '--scp-flag=-o',
      '--scp-flag=BatchMode=yes',
      '--scp-flag=-o',
      '--scp-flag=ConnectTimeout=20',
      '--scp-flag=-o',
      '--scp-flag=StrictHostKeyChecking=no',
      '--scp-flag=-o',
      '--scp-flag=UserKnownHostsFile=/dev/null',
      '--scp-flag=-o',
      '--scp-flag=LogLevel=ERROR',
      local,
      `${box}:${dest}`,
    ]
    await this.ok(args, {kind: 'scp', retryTransport: true})
  }

  async pull(box: string, remote: string, local: string): Promise<void> {
    const src = this.remotePath(remote)
    const iap = this.useIap(box)
    const args = [
      'compute',
      'scp',
      '--project',
      this.cfg.project,
      '--zone',
      this.zoneFor(box),
      '--quiet',
      '--compress',
      ...(iap ? ['--tunnel-through-iap'] : []),
      '--scp-flag=-o',
      '--scp-flag=BatchMode=yes',
      '--scp-flag=-o',
      '--scp-flag=ConnectTimeout=20',
      '--scp-flag=-o',
      '--scp-flag=StrictHostKeyChecking=no',
      '--scp-flag=-o',
      '--scp-flag=UserKnownHostsFile=/dev/null',
      '--scp-flag=-o',
      '--scp-flag=LogLevel=ERROR',
      `${box}:${src}`,
      local,
    ]
    await this.ok(args, {kind: 'scp', retryTransport: true})
  }

  private async settle(args: string[], box: string, done: (b: Box | undefined) => boolean): Promise<void> {
    try {
      await this.ok(args, {retryTransport: true})
    } catch (e) {
      const now = await this.get(box).catch((x) => (this.isNotFound(x) ? undefined : null))
      if (now !== null && done(now)) return
      throw e
    }
  }

  async suspend(box: string): Promise<void> {
    await this.settle(
      ['compute', 'instances', 'stop', box, '--project', this.cfg.project, '--zone', this.zoneFor(box), '--quiet'],
      box,
      (b) => b?.state === 'suspended',
    )
  }

  async resume(box: string): Promise<void> {
    await this.settle(
      ['compute', 'instances', 'start', box, '--project', this.cfg.project, '--zone', this.zoneFor(box), '--quiet'],
      box,
      (b) => b?.state === 'running',
    )
    await this.waitForSsh(box)
  }

  async remove(box: string): Promise<void> {
    await this.settle(
      ['compute', 'instances', 'delete', box, '--project', this.cfg.project, '--zone', this.zoneFor(box), '--delete-disks=all', '--quiet'],
      box,
      (b) => !b || b.state === 'deleted',
    )
    this.zoneCache.delete(box)
    this.iapCache.delete(box)
  }

  async snapshots(): Promise<Snapshot[]> {
    const args = [
      'compute',
      'images',
      'list',
      '--project',
      this.cfg.project,
      '--no-standard-images',
      '--format',
      'json',
      '--quiet',
    ]
    const raw = await this.ok(args, {kind: 'list'})
    const images = JSON.parse(raw || '[]') as {name: string; status?: string}[]
    return images.map((i) => ({name: i.name, status: i.status, sizeLocked: false}))
  }

  async gpuBox(gpu: string): Promise<GpuBox> {
    return gcpGpuSpec(gpu)
  }

  isTransportFailure(err: unknown): boolean {
    return err instanceof ProviderError && err.provider === 'gcp' && err.transport
  }

  isNotFound(err: unknown): boolean {
    if (err instanceof ProviderError) return err.notFound || gcpNotFound(err.stderr)
    return false
  }

  remotePath(tildePath: string): string {
    return tildePath.replace(/^~\/?/, '').replace(/^\/data\/home\/?/, '')
  }

  async streamExec(box: string, command: string[], o: {stdin?: Blob | ReturnType<typeof Bun.file>} = {}): Promise<number> {
    const iap = this.useIap(box)
    const args = [
      'compute',
      'ssh',
      box,
      '--project',
      this.cfg.project,
      '--zone',
      this.zoneFor(box),
      '--quiet',
      ...(iap ? ['--tunnel-through-iap'] : []),
      ...(o.stdin !== undefined ? ['--ssh-flag=-T'] : []),
      '--ssh-flag=-o',
      '--ssh-flag=StrictHostKeyChecking=no',
      '--ssh-flag=-o',
      '--ssh-flag=UserKnownHostsFile=/dev/null',
      '--ssh-flag=-o',
      '--ssh-flag=LogLevel=ERROR',
    ]
    if (command.length) {
      args.push('--command', command.map((c) => (/^[A-Za-z0-9_./:-]+$/.test(c) ? c : q(c))).join(' '))
    }
    const p = Bun.spawn([...gcloudBin(), ...args], {
      stdin: o.stdin ?? 'inherit',
      stdout: 'inherit',
      stderr: 'inherit',
      env: {...process.env, CLOUDSDK_CORE_DISABLE_PROMPTS: '1'},
    })
    return p.exited
  }

  async portForward(box: string, localPort: number, remotePort: number): Promise<number> {
    const iap = this.useIap(box)
    const args = [
      'compute',
      'ssh',
      box,
      '--project',
      this.cfg.project,
      '--zone',
      this.zoneFor(box),
      '--quiet',
      ...(iap ? ['--tunnel-through-iap'] : []),
      '--',
      '-N',
      '-L',
      `${localPort}:127.0.0.1:${remotePort}`,
      '-o',
      'ServerAliveInterval=15',
      '-o',
      'ExitOnForwardFailure=yes',
      '-o',
      'StrictHostKeyChecking=no',
      '-o',
      'UserKnownHostsFile=/dev/null',
    ]
    const p = Bun.spawn([...gcloudBin(), ...args], {
      stdin: 'inherit',
      stdout: 'inherit',
      stderr: 'inherit',
      env: {...process.env, CLOUDSDK_CORE_DISABLE_PROMPTS: '1'},
    })
    return p.exited
  }

  async saveImage(box: string, name: string): Promise<void> {
    const imageName = sanitizeGceName(name)
    // GCE requires stopping the instance before creating a clean custom image from its boot disk.
    await this.suspend(box)
    await this.ok(
      [
        'compute',
        'images',
        'create',
        imageName,
        '--project',
        this.cfg.project,
        '--source-disk',
        box,
        '--source-disk-zone',
        this.zoneFor(box),
        '--labels',
        'managed-by=supercomputer,sc=1',
        '--quiet',
      ],
      {kind: 'create'},
    )
  }

  async doctor(): Promise<DoctorReport> {
    const checks: DoctorCheck[] = []
    const bin = process.env.GCLOUD_BIN ?? 'gcloud'
    const hasGcloud = hasBinary(bin)
    checks.push({
      name: 'gcloud CLI',
      ok: hasGcloud,
      detail: hasGcloud ? `found (${bin})` : 'not found on PATH',
      hint: hasGcloud ? undefined : 'Install Google Cloud SDK: https://cloud.google.com/sdk/docs/install',
    })
    if (!hasGcloud) return {provider: 'gcp', ok: false, checks}

    const auth = await runGcloudOnce(['auth', 'list', '--filter=status:ACTIVE', '--format=value(account)', '--quiet'], undefined, 20_000)
    const acct = auth.stdout.trim().split('\n').filter(Boolean)[0]
    checks.push({
      name: 'gcloud auth',
      ok: auth.code === 0 && Boolean(acct),
      detail: acct ? `signed in as ${acct}` : 'no active gcloud account',
      hint: acct ? undefined : 'Run `gcloud auth login`',
    })

    const hasProject = Boolean(this.cfg.project)
    checks.push({
      name: 'GCP project',
      ok: hasProject,
      detail: hasProject ? `${this.cfg.project} (zone: ${this.cfg.zone})` : 'not configured',
      hint: hasProject ? undefined : 'Set SUPERCOMPUTER_GCP_PROJECT or run `gcloud config set project <PROJECT>`',
    })

    if (hasProject && acct) {
      const apis = await runGcloudOnce(
        ['services', 'list', '--enabled', '--project', this.cfg.project, '--format=value(config.name)', '--quiet'],
        undefined,
        30_000,
      )
      const enabled = new Set(apis.stdout.trim().split('\n').filter(Boolean))
      const hasCompute = enabled.has('compute.googleapis.com')
      checks.push({
        name: 'Compute Engine API',
        ok: apis.code === 0 && hasCompute,
        detail: hasCompute ? 'compute.googleapis.com enabled' : 'compute.googleapis.com not enabled (or insufficient permission to list services)',
        hint: hasCompute ? undefined : `Run \`gcloud services enable compute.googleapis.com --project=${this.cfg.project}\``,
      })
      const hasIap = enabled.has('iap.googleapis.com')
      checks.push({
        name: 'IAP API',
        ok: this.cfg.iap === true ? hasIap : true,
        detail: hasIap ? 'iap.googleapis.com enabled (IAP tunneling ready)' : 'iap.googleapis.com not enabled (direct SSH still works)',
        hint: hasIap ? undefined : `Optional: \`gcloud services enable iap.googleapis.com --project=${this.cfg.project}\``,
      })
      const net = await runGcloudOnce(
        ['compute', 'networks', 'list', '--project', this.cfg.project, '--format=value(name)', '--quiet'],
        undefined,
        30_000,
      )
      const nets = net.stdout.trim().split('\n').filter(Boolean)
      checks.push({
        name: 'VPC network',
        ok: net.code === 0 && nets.length > 0,
        detail: nets.length ? `available: ${nets.join(', ')}` : 'no VPC networks found',
        hint: nets.length ? undefined : 'Create a VPC network or configure [gcp] network in supercomputer.toml',
      })
      if (this.cfg.bucket) {
        const bkt = await runGcloudOnce(
          ['storage', 'buckets', 'describe', `gs://${this.cfg.bucket.split('/')[0]}`, '--project', this.cfg.project, '--format=value(name)', '--quiet'],
          undefined,
          30_000,
        )
        checks.push({
          name: 'GCS bucket',
          ok: bkt.code === 0,
          detail: bkt.code === 0 ? `gs://${this.cfg.bucket} accessible` : `gs://${this.cfg.bucket} not accessible`,
          hint: bkt.code === 0 ? undefined : `Create or grant access to gs://${this.cfg.bucket.split('/')[0]}`,
        })
      }
    }

    return {provider: 'gcp', ok: checks.every((c) => c.ok), checks}
  }
}

export function createGcpProvider(o: {cli?: Partial<GcpConfig>; repoGcp?: GcpConfig; requireProject?: boolean} = {}): GcpProvider {
  return new GcpProvider(resolveGcpConfig({cli: o.cli, repoGcp: o.repoGcp, requireProject: o.requireProject}))
}
