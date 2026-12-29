// Compute provider abstraction: Google Cloud Compute Engine ('gcp', primary/default) and Instabox ('instabox',
// optional secondary provider). All lifecycle, exec, file sync, image, port-forward, and diagnostic operations flow
// through ComputeProvider so the proven batch rule (src/batch.ts), warm-pool decisions (src/pool.ts), runner
// (src/run.ts), reaper (src/reaper.ts), and controller-less peers (src/peer.ts) remain provider-agnostic.

export type ProviderName = 'gcp' | 'instabox'

export type Box = {
  id: string
  name: string
  state: string
  vcpus?: number
  memMiB?: number
  spec?: {vcpus?: number; memMiB?: number}
  metadata?: Record<string, string>
  createdAt?: string
  updatedAt?: string
  autoSuspendedAt?: string | null
  deleteAt?: string | null
  // Provider-specific extras (optional, informational)
  provider?: ProviderName
  zone?: string
  machineType?: string
  externalIp?: string
  internalIp?: string
  spot?: boolean
}

export type Exec = {stdout: string; stderr: string; exitCode: number}

export type CreateOptions = {
  name: string
  vcpus: number
  memMiB: number
  snapshot?: string
  template?: string
  gpu?: string
  meta: Record<string, string>
  autoSuspend?: string
  secrets?: string[]
  setupFile?: string
  deleteAfter?: string
  // Optional GCP-specific overrides
  spot?: boolean
  pool?: string
}

export type GpuBox = {
  template: string
  vcpus: number
  memMiB: number
  machineType?: string
  accelerator?: string
}

export type Snapshot = {
  name: string
  status?: string
  sizeLocked?: boolean
  defaultSpec?: {vcpus: number; memMiB: number}
}

export type DoctorCheck = {
  name: string
  ok: boolean
  detail: string
  hint?: string
}

export type DoctorReport = {
  provider: ProviderName
  ok: boolean
  checks: DoctorCheck[]
}

export class ProviderError extends Error {
  constructor(
    readonly provider: ProviderName,
    readonly args: string[],
    readonly code: number,
    readonly stderr: string,
    readonly transport = false,
    readonly notFound = false,
  ) {
    super(`${provider} ${args.slice(0, 3).join(' ')} exited ${code}: ${stderr.trim().split('\n').slice(-2).join(' ')}`)
    this.name = 'ProviderError'
  }
}

export interface ComputeProvider {
  readonly name: ProviderName
  readonly defaultDeleteAfter: string
  /** Optional display summary (e.g. "gcp (project=..., zone=...)") */
  describe(): string
  create(o: CreateOptions): Promise<Box>
  list(meta: Record<string, string>): Promise<Box[]>
  get(box: string): Promise<Box>
  exec(box: string, script: string, o?: {stdin?: Blob | string; timeout?: number; idempotent?: boolean}): Promise<Exec>
  push(box: string, local: string, remote: string): Promise<void>
  pull(box: string, remote: string, local: string): Promise<void>
  suspend(box: string): Promise<void>
  resume(box: string): Promise<void>
  remove(box: string): Promise<void>
  snapshots(): Promise<Snapshot[]>
  gpuBox(gpu: string): Promise<GpuBox>
  isTransportFailure(err: unknown): boolean
  isNotFound(err: unknown): boolean
  /** Translate a tilde-prefixed path (e.g. ~/sc/trees/foo.tgz) to the path expected by push/pull. */
  remotePath(tildePath: string): string
  /** Run an interactive or streaming command on the box (inherits stdout/stderr). */
  streamExec(box: string, command: string[], o?: {stdin?: Blob | ReturnType<typeof Bun.file>}): Promise<number>
  /** Forward localPort -> remotePort on the box. Blocks until closed; returns exit code. */
  portForward(box: string, localPort: number, remotePort: number): Promise<number>
  /** Save a reusable snapshot/custom image from the box. */
  saveImage(box: string, name: string): Promise<void>
  /** Check credentials, project/account, APIs, and transport readiness. */
  doctor(): Promise<DoctorReport>
}
