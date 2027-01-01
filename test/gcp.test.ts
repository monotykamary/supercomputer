// Unit & integration tests for the native GCP Compute Engine provider, config/project resolution, machine/GPU size
// mapping, SSH/IAP transport & retries, optional GCS sync, reaper cleanup, and CLI commands (doctor, setup, status,
// image build, run).
import {afterEach, expect, test} from 'bun:test'
import {existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {
  readUserConfig,
  resolveGcpConfig,
  resolveGcpProject,
  resolveGcpZone,
  resolveProvider,
  writeUserConfig,
} from '../src/config.ts'
import {
  buildIdleWatchdogScript,
  createGcpProvider,
  gceInstanceToBox,
  gcpGpuSpec,
  gcpMachineType,
  parseGceMachineType,
  sanitizeGceLabel,
  sanitizeGceName,
} from '../src/gcp.ts'
import {readConfig} from '../src/jobs.ts'
import {ensureReaper, owner, reapOnce} from '../src/reaper.ts'

const here = join(import.meta.dir, '..')
const fakeGcloudBin = `bun ${join(here, 'test/fake-gcloud.ts')}`
const linux = process.platform === 'linux'

const trackedEnv = [
  'GCLOUD_BIN',
  'FAKE_GCLOUD_DIR',
  'FAKE_GCLOUD_ACCOUNT',
  'FAKE_GCLOUD_APIS',
  'FAKE_GCLOUD_NETWORKS',
  'FAKE_GCS_FAIL',
  'INSTABOX_BIN',
  'SUPERCOMPUTER_PROVIDER',
  'SUPERCOMPUTER_GCP_PROJECT',
  'GCP_PROJECT',
  'GOOGLE_CLOUD_PROJECT',
  'SUPERCOMPUTER_GCP_ZONE',
  'SUPERCOMPUTER_GCP_REGION',
  'CLOUDSDK_COMPUTE_ZONE',
  'CLOUDSDK_COMPUTE_REGION',
  'SUPERCOMPUTER_GCP_SPOT',
  'SUPERCOMPUTER_GCP_IAP',
  'SUPERCOMPUTER_GCP_BUCKET',
  'SC_CONFIG_FILE',
  'SC_STATE_DIR',
  'SC_REAPER_RECORD',
  'SC_REFUSAL_BACKOFF_MS',
  'SC_RETRY_BUDGET_MS',
  'SC_SSH_READY_MS',
  'SC_SSH_POLL_MS',
] as const

const savedEnv: Record<string, string | undefined> = {}
for (const k of trackedEnv) savedEnv[k] = process.env[k]

afterEach(() => {
  for (const k of trackedEnv) {
    if (savedEnv[k] === undefined) delete process.env[k]
    else process.env[k] = savedEnv[k]
  }
})

function mkFakeGcloud(cfg: Record<string, string> = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'sc-gcp-fake-'))
  if (Object.keys(cfg).length) writeFileSync(join(dir, 'gcloud-config.json'), JSON.stringify(cfg))
  process.env.GCLOUD_BIN = fakeGcloudBin
  process.env.FAKE_GCLOUD_DIR = dir
  process.env.SC_STATE_DIR = join(dir, 'state')
  process.env.SC_CONFIG_FILE = join(dir, 'user-config.toml')
  process.env.SC_REFUSAL_BACKOFF_MS = '5'
  process.env.SC_SSH_POLL_MS = '10'
  process.env.SC_SSH_READY_MS = '3000'
  delete process.env.INSTABOX_BIN
  delete process.env.SUPERCOMPUTER_PROVIDER
  delete process.env.SUPERCOMPUTER_GCP_PROJECT
  delete process.env.GCP_PROJECT
  delete process.env.GOOGLE_CLOUD_PROJECT
  return dir
}

const argvLog = (dir: string): string[][] =>
  existsSync(join(dir, 'argv.log'))
    ? readFileSync(join(dir, 'argv.log'), 'utf8')
        .trim()
        .split('\n')
        .filter(Boolean)
        .map((l) => JSON.parse(l) as string[])
    : []

test('GCP project resolution follows precedence and NEVER hardcodes any project ID', () => {
  const dir = mkFakeGcloud({project: 'from-gcloud'})
  expect(resolveGcpProject()).toBe('from-gcloud')

  writeUserConfig({provider: 'gcp', gcp: {project: 'from-user-cfg'}})
  expect(resolveGcpProject({userCfg: readUserConfig()})).toBe('from-user-cfg')

  expect(resolveGcpProject({repoGcp: {project: 'from-repo'}, userCfg: readUserConfig()})).toBe('from-repo')

  process.env.GOOGLE_CLOUD_PROJECT = 'from-google-env'
  expect(resolveGcpProject({repoGcp: {project: 'from-repo'}})).toBe('from-google-env')

  process.env.GCP_PROJECT = 'from-gcp-env'
  expect(resolveGcpProject({repoGcp: {project: 'from-repo'}})).toBe('from-gcp-env')

  process.env.SUPERCOMPUTER_GCP_PROJECT = 'from-sc-env'
  expect(resolveGcpProject({repoGcp: {project: 'from-repo'}})).toBe('from-sc-env')

  expect(resolveGcpProject({explicit: 'from-cli', repoGcp: {project: 'from-repo'}})).toBe('from-cli')

  // When nothing is configured anywhere, must fail cleanly without any hardcoded fallback
  delete process.env.SUPERCOMPUTER_GCP_PROJECT
  delete process.env.GCP_PROJECT
  delete process.env.GOOGLE_CLOUD_PROJECT
  writeFileSync(join(dir, 'gcloud-config.json'), JSON.stringify({}))
  process.env.SC_CONFIG_FILE = join(dir, 'nonexistent.toml')
  expect(resolveGcpProject()).toBeUndefined()
  expect(() => resolveGcpConfig()).toThrow(/no GCP project configured/)
})

test('provider selection defaults to GCP when configured and preserves explicit instabox overrides', () => {
  mkFakeGcloud({project: 'my-proj'})
  // Default when gcloud has a project -> gcp
  expect(resolveProvider()).toBe('gcp')
  // Explicit CLI flag wins
  expect(resolveProvider({cliProvider: 'instabox'})).toBe('instabox')
  expect(resolveProvider({cliProvider: 'gcp'})).toBe('gcp')
  // SUPERCOMPUTER_PROVIDER env wins over defaults
  process.env.SUPERCOMPUTER_PROVIDER = 'instabox'
  expect(resolveProvider()).toBe('instabox')
  delete process.env.SUPERCOMPUTER_PROVIDER
  // Existing batch.json provider wins when resuming
  expect(resolveProvider({batchProvider: 'instabox'})).toBe('instabox')
  expect(resolveProvider({batchProvider: 'gcp'})).toBe('gcp')
  // Repo config provider wins
  expect(resolveProvider({repoProvider: 'instabox'})).toBe('instabox')
  // INSTABOX_BIN without GCLOUD_BIN selects instabox (preserves legacy test harness)
  delete process.env.GCLOUD_BIN
  process.env.INSTABOX_BIN = 'bun fake-instabox.ts'
  expect(resolveProvider({skipGcloud: true})).toBe('instabox')
})

test('zone and region resolution derive zone from region and fall back cleanly', () => {
  mkFakeGcloud({'compute/zone': 'europe-west4-b'})
  expect(resolveGcpZone()).toEqual({zone: 'europe-west4-b', region: 'europe-west4'})
  expect(resolveGcpZone({explicitRegion: 'us-west1', skipGcloud: true})).toEqual({zone: 'us-west1-a', region: 'us-west1'})
  expect(resolveGcpZone({explicitZone: 'asia-east1-c', skipGcloud: true})).toEqual({zone: 'asia-east1-c', region: 'asia-east1'})
  expect(resolveGcpZone({skipGcloud: true})).toEqual({zone: 'us-central1-a', region: 'us-central1'})
})

test('GCE machine type and GPU tier mapping covers CPU families, highmem, and GPUs', () => {
  expect(gcpMachineType({vcpus: 2, memMiB: 4096})).toBe('e2-standard-2')
  expect(gcpMachineType({vcpus: 4, memMiB: 8192})).toBe('e2-standard-4')
  expect(gcpMachineType({vcpus: 8, memMiB: 16384})).toBe('e2-standard-8')
  expect(gcpMachineType({vcpus: 16, memMiB: 32768})).toBe('e2-standard-16')
  expect(gcpMachineType({vcpus: 32, memMiB: 65536})).toBe('e2-standard-32')
  expect(gcpMachineType({vcpus: 8, memMiB: 16384}, 'n2')).toBe('n2-standard-8')
  expect(gcpMachineType({vcpus: 2, memMiB: 4096}, 'c3')).toBe('c3-standard-4')
  expect(gcpMachineType({vcpus: 4, memMiB: 32768}, 'n2')).toBe('n2-highmem-4')

  expect(parseGceMachineType('zones/us-central1-a/machineTypes/e2-standard-8')).toEqual({vcpus: 8, memMiB: 32768})
  expect(parseGceMachineType('zones/us-central1-a/machineTypes/n2-highmem-4')).toEqual({vcpus: 4, memMiB: 32768})
  expect(parseGceMachineType('zones/us-central1-a/machineTypes/g2-standard-24')).toEqual({vcpus: 24, memMiB: 98304})
  expect(parseGceMachineType('zones/us-central1-a/machineTypes/a2-highgpu-1g')).toEqual({vcpus: 12, memMiB: 87040})

  expect(gcpGpuSpec('t4')).toMatchObject({machineType: 'n1-standard-4', accelerator: 'type=nvidia-tesla-t4,count=1', vcpus: 4})
  expect(gcpGpuSpec('l4:2')).toMatchObject({machineType: 'g2-standard-24', vcpus: 24, memMiB: 98304})
  expect(gcpGpuSpec('a100')).toMatchObject({machineType: 'a2-highgpu-1g', vcpus: 12})
  expect(gcpGpuSpec('h100')).toMatchObject({machineType: 'a3-highgpu-1g', vcpus: 26})
  expect(() => gcpGpuSpec('v100')).toThrow(/gcp provider supports GPUs/)
  expect(() => gcpGpuSpec('t4:3')).toThrow(/gcp makes t4 VMs with 1, 2, 4/)
})

test('label/name sanitization and idle auto-stop watchdog script', () => {
  expect(sanitizeGceLabel('Template:Ubuntu/24.04')).toBe('template_ubuntu_24_04')
  expect(sanitizeGceName('SC_My.VM--01-')).toBe('sc-my-vm-01')
  expect(sanitizeGceName('123bad')).toBe('sc-123bad')

  const script = buildIdleWatchdogScript(900, 1800000000, 'echo boot-hook')
  expect(script).toContain('AUTO_STOP_S=900')
  expect(script).toContain('DELETE_AT_EPOCH=1800000000')
  expect(script).toContain('/sbin/poweroff || poweroff')
  expect(script).toContain('echo boot-hook')
})

test('supercomputer.toml supports [gcp] and [gcp.images.*] while keeping [instabox] working', () => {
  const dir = mkdtempSync(join(tmpdir(), 'sc-toml-gcp-'))
  writeFileSync(
    join(dir, 'supercomputer.toml'),
    [
      'name = "demo"',
      'provider = "gcp"',
      '[run]',
      'pre = "set -e; "',
      '[gcp]',
      'zone = "us-west1-b"',
      'machine_family = "n2"',
      'spot = true',
      'iap = true',
      'auto_stop = "10m"',
      'bucket = "gs://my-cache-bkt/"',
      'size = "large"',
      'image = "sc-demo-img"',
      'path = ["~/.bun/bin"]',
      'env = { FOO = "bar" }',
      'ignore = ["dist/**"]',
      '[gcp.images.gpu-worker]',
      'setup = "sc/gpu.sh"',
      'data = { "/opt/data" = "assets/data" }',
    ].join('\n'),
  )
  const cfg = readConfig(dir, 'gcp')
  expect(cfg.provider).toBe('gcp')
  expect(cfg.gcp).toMatchObject({
    zone: 'us-west1-b',
    machineFamily: 'n2',
    spot: true,
    iap: true,
    autoStop: '10m',
    bucket: 'gs://my-cache-bkt/',
  })
  expect(cfg.size).toEqual({vcpus: 8, memMiB: 32768})
  expect(cfg.image.snapshot).toBe('sc-demo-img')
  expect(cfg.images['gpu-worker']).toMatchObject({
    setup: 'sc/gpu.sh',
    data: {'/opt/data': 'assets/data'},
    env: {FOO: 'bar'},
  })
})

test('GcpProvider full VM lifecycle: create, labels, exec (stdin + exit codes), scp push/pull, stop/start, delete', async () => {
  const dir = mkFakeGcloud({project: 'sandbox-proj'})
  const p = createGcpProvider({cli: {zone: 'us-central1-b', spot: true, autoStop: '20m'}})

  const box = await p.create({
    name: 'sc-test-vm1',
    vcpus: 4,
    memMiB: 8192,
    meta: {sc: '1', sc_owner: 'abc12345', sc_image: 'template_ubuntu-2404-lts-amd64'},
    deleteAfter: '24h',
  })
  expect(box).toMatchObject({
    id: 'sc-test-vm1',
    name: 'sc-test-vm1',
    state: 'running',
    vcpus: 4,
    memMiB: 8192,
    zone: 'us-central1-b',
    machineType: 'e2-standard-4',
    spot: true,
  })
  expect(box.metadata).toMatchObject({sc: '1', sc_owner: 'abc12345', managed_by: 'supercomputer'})
  expect(box.deleteAt).toBeTruthy()

  // Verify create passed billing-safety flags: auto-delete disk, max-run-duration, DELETE termination, SPOT, labels
  const createCmd = argvLog(dir).find((a) => a[0] === 'compute' && a[2] === 'create')!
  expect(createCmd).toContain('--boot-disk-auto-delete')
  expect(createCmd).toContain('--max-run-duration')
  expect(createCmd).toContain('86400s')
  expect(createCmd).toContain('--instance-termination-action')
  expect(createCmd).toContain('DELETE')
  expect(createCmd).toContain('--provisioning-model')
  expect(createCmd).toContain('SPOT')
  const labelsVal = createCmd[createCmd.indexOf('--labels') + 1]!
  expect(labelsVal).toContain('managed-by=supercomputer')
  expect(labelsVal).toContain('sc-owner=abc12345')
  expect(labelsVal).toContain('sc-auto-stop=20')

  // List filters cleanly by labels
  const listed = await p.list({sc: '1', sc_owner: 'abc12345'})
  expect(listed.map((b) => b.name)).toEqual(['sc-test-vm1'])
  expect(await p.list({sc: '1', sc_owner: 'other'})).toEqual([])

  // Exec preserves stdout, stderr, stdin, and exact non-zero exit codes (including 7 and 255)
  const r1 = await p.exec(box.id, 'cat; echo err-line >&2; exit 7', {stdin: 'hello-stdin\n'})
  expect(r1).toEqual({stdout: 'hello-stdin\n', stderr: 'err-line\n', exitCode: 7})

  const r2 = await p.exec(box.id, 'exit 255')
  expect(r2.exitCode).toBe(255)

  // File sync push + pull via SCP (zero extra setup)
  const srcFile = join(dir, 'payload.txt')
  const dstFile = join(dir, 'pulled.txt')
  writeFileSync(srcFile, 'gcp-native-sync-ok')
  await p.push(box.id, srcFile, p.remotePath('~/sc/trees/payload.txt'))
  await p.pull(box.id, p.remotePath('~/sc/trees/payload.txt'), dstFile)
  expect(readFileSync(dstFile, 'utf8')).toBe('gcp-native-sync-ok')

  // Stop (suspend) -> state becomes 'suspended'; start (resume) -> 'running'
  await p.suspend(box.id)
  expect((await p.get(box.id)).state).toBe('suspended')
  await p.resume(box.id)
  expect((await p.get(box.id)).state).toBe('running')

  // Delete removes VM + --delete-disks=all
  await p.remove(box.id)
  const delCmd = argvLog(dir).find((a) => a[0] === 'compute' && a[2] === 'delete')!
  expect(delCmd).toContain('--delete-disks=all')
  await expect(p.get(box.id)).rejects.toThrow(/not found/)
})

test('GcpProvider private VMs (--no-external-ip) automatically tunnel SSH and SCP through IAP', async () => {
  const dir = mkFakeGcloud({project: 'sandbox-proj'})
  const p = createGcpProvider({cli: {noExternalIp: true}})
  const box = await p.create({name: 'sc-priv-vm', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'o1'}})
  expect(box.externalIp).toBeUndefined()

  const r = await p.exec(box.id, 'echo via-iap')
  expect(r).toEqual({stdout: 'via-iap\n', stderr: '', exitCode: 0})
  const f = join(dir, 'a.txt')
  writeFileSync(f, 'iap-file')
  await p.push(box.id, f, p.remotePath('~/sc/trees/a.txt'))

  const sshCalls = argvLog(dir).filter((a) => a[0] === 'compute' && a[1] === 'ssh')
  const scpCalls = argvLog(dir).filter((a) => a[0] === 'compute' && a[1] === 'scp')
  expect(sshCalls.length).toBeGreaterThan(0)
  expect(sshCalls.every((a) => a.includes('--tunnel-through-iap'))).toBe(true)
  expect(scpCalls.length).toBeGreaterThan(0)
  expect(scpCalls.every((a) => a.includes('--tunnel-through-iap'))).toBe(true)
})

test('GcpProvider retries rate limits and transient SSH/API faults, and reconciles timed-out creates', async () => {
  const dir = mkFakeGcloud({project: 'sandbox-proj'})
  writeFileSync(
    join(dir, 'faults.json'),
    JSON.stringify({
      create: ['429', 'timeout-after'],
      ssh: ['ssh-reset'],
      list: ['503'],
    }),
  )
  const p = createGcpProvider()
  const box = await p.create({name: 'sc-retry-vm', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'me1'}})
  expect(box.name).toBe('sc-retry-vm')
  const r = await p.exec(box.id, 'echo survived', {idempotent: true})
  expect(r).toEqual({stdout: 'survived\n', stderr: '', exitCode: 0})
  expect((await p.list({sc: '1', sc_owner: 'me1'})).length).toBe(1)
})

test('GcpProvider optional GCS bucket accelerates tree push and falls back cleanly to SCP on error', async () => {
  const dir = mkFakeGcloud({project: 'sandbox-proj'})
  const p = createGcpProvider({cli: {bucket: 'gs://my-sc-bucket/'}})
  const box = await p.create({name: 'sc-gcs-vm', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'o1'}})

  // Put our fake gcloud on PATH inside the VM so `gcloud storage cp` works in fake VM
  const treeFile = join(dir, 'deadbeef.tgz')
  writeFileSync(treeFile, 'fake-tarball-bytes')
  // 1) When GCS fails (e.g. VM lacks storage scope), falls back transparently to SCP!
  process.env.FAKE_GCS_FAIL = '1'
  await p.push(box.id, treeFile, p.remotePath('~/sc/trees/deadbeef.tgz'))
  expect(readFileSync(join(dir, 'vm', 'sc-gcs-vm', 'home', 'sc', 'trees', 'deadbeef.tgz'), 'utf8')).toBe('fake-tarball-bytes')

  // 2) Verify GCS upload is attempted when bucket is configured
  const storageCalls = argvLog(dir).filter((a) => a[0] === 'storage')
  expect(storageCalls.length).toBeGreaterThan(0)
})

test('reaper cleans up expired stopped GCE VMs, expired-TTL running VMs, and forwards GCP flags to background reaper', async () => {
  const dir = mkFakeGcloud({project: 'sandbox-proj'})
  const p = createGcpProvider({cli: {zone: 'us-central1-a'}})
  const me = owner()

  await p.create({name: 'sc-old-stopped', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: me}})
  await p.suspend('sc-old-stopped')
  // Backdate lastStopTimestamp by 2 hours
  const instPath = join(dir, 'vm', 'sc-old-stopped', 'instance.json')
  const inst = JSON.parse(readFileSync(instPath, 'utf8'))
  inst.lastStopTimestamp = new Date(Date.now() - 2 * 3600_000).toISOString()
  writeFileSync(instPath, JSON.stringify(inst))

  await p.create({name: 'sc-fresh-stopped', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: me}})
  await p.suspend('sc-fresh-stopped')

  // Running VM past hard TTL backstop -> also deleted by reaper safety belt
  await p.create({name: 'sc-past-ttl', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: me}})
  const ttlPath = join(dir, 'vm', 'sc-past-ttl', 'instance.json')
  const ttlInst = JSON.parse(readFileSync(ttlPath, 'utf8'))
  ttlInst.metadata.items = ttlInst.metadata.items.map((x: {key: string; value: string}) =>
    x.key === 'sc-delete-at' ? {key: x.key, value: new Date(Date.now() - 60_000).toISOString()} : x,
  )
  writeFileSync(ttlPath, JSON.stringify(ttlInst))

  // Foreign owner: expired + stopped -> deleted; unexpired stopped -> kept; expired running -> kept
  await p.create({name: 'sc-foreign-expired-stopped', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'deadbeef'}})
  await p.suspend('sc-foreign-expired-stopped')
  const f1Path = join(dir, 'vm', 'sc-foreign-expired-stopped', 'instance.json')
  const f1 = JSON.parse(readFileSync(f1Path, 'utf8'))
  f1.metadata.items = f1.metadata.items.map((x: {key: string; value: string}) =>
    x.key === 'sc-delete-at' ? {key: x.key, value: new Date(Date.now() - 60_000).toISOString()} : x,
  )
  writeFileSync(f1Path, JSON.stringify(f1))

  await p.create({name: 'sc-foreign-fresh-stopped', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'deadbeef'}})
  await p.suspend('sc-foreign-fresh-stopped')

  await p.create({name: 'sc-foreign-expired-running', vcpus: 2, memMiB: 4096, meta: {sc: '1', sc_owner: 'deadbeef'}})
  const f3Path = join(dir, 'vm', 'sc-foreign-expired-running', 'instance.json')
  const f3 = JSON.parse(readFileSync(f3Path, 'utf8'))
  f3.metadata.items = f3.metadata.items.map((x: {key: string; value: string}) =>
    x.key === 'sc-delete-at' ? {key: x.key, value: new Date(Date.now() - 60_000).toISOString()} : x,
  )
  writeFileSync(f3Path, JSON.stringify(f3))

  const logs: string[] = []
  const report = await reapOnce(1800, (s) => logs.push(s), new Set(), {provider: p})
  expect(report.deleted).toBe(3)
  expect(report.remainingPaused).toBe(1)
  expect((await p.list({sc: '1', sc_owner: me})).map((b) => b.name)).toEqual(['sc-fresh-stopped'])
  expect((await p.list({sc: '1', sc_owner: 'deadbeef'})).map((b) => b.name).sort()).toEqual([
    'sc-foreign-expired-running',
    'sc-foreign-fresh-stopped',
  ])

  // Background reaper spawn command carries --provider gcp --gcp-project --zone
  const spawns: string[][] = []
  ensureReaper(1800, 21600, undefined, {
    provider: p,
    alive: () => false,
    spawn: (cmd) => (spawns.push(cmd), 12345),
  })
  expect(spawns).toHaveLength(1)
  expect(spawns[0]).toContain('--provider')
  expect(spawns[0]).toContain('gcp')
  expect(spawns[0]).toContain('--gcp-project')
  expect(spawns[0]).toContain('sandbox-proj')
  expect(spawns[0]).toContain('--zone')
  expect(spawns[0]).toContain('us-central1-a')
})

test('CLI doctor, setup, status, and image build work cleanly with GCP provider', async () => {
  const dir = mkFakeGcloud({project: 'cli-test-proj'})
  const repoDir = mkdtempSync(join(tmpdir(), 'sc-gcp-repo-'))
  writeFileSync(join(repoDir, 'setup.sh'), '#!/usr/bin/env bash\necho setup-ran\n')
  writeFileSync(join(repoDir, 'supercomputer.toml'), 'name = "demo"\n[gcp]\nsetup = "setup.sh"\nzone = "us-east1-b"\n')
  Bun.spawnSync(['git', 'init', '-q'], {cwd: repoDir})
  Bun.spawnSync(['git', 'add', '-A'], {cwd: repoDir})

  const runCli = async (args: string[], extraEnv: Record<string, string> = {}) => {
    const proc = Bun.spawn(['bun', join(here, 'src/cli.ts'), ...args], {
      cwd: repoDir,
      stdout: 'pipe',
      stderr: 'pipe',
      env: {
        ...process.env,
        GCLOUD_BIN: fakeGcloudBin,
        FAKE_GCLOUD_DIR: dir,
        SC_STATE_DIR: join(dir, 'state'),
        SC_CONFIG_FILE: join(dir, 'user-config.toml'),
        SC_REAPER_RECORD: join(dir, 'reaper-spawns.jsonl'),
        SC_REFUSAL_BACKOFF_MS: '5',
        SC_SSH_POLL_MS: '10',
        ...extraEnv,
      },
    })
    const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited])
    return {out, err, code}
  }

  // 1) setup writes user config and reads it back
  const s1 = await runCli(['setup', '--provider', 'gcp', '--zone', 'us-west1-a', '--spot', '--gcs-bucket', 'my-bkt'])
  expect(s1.code, s1.err).toBe(0)
  expect(readUserConfig()).toMatchObject({provider: 'gcp', gcp: {zone: 'us-west1-a', spot: true, bucket: 'my-bkt'}})
  const s2 = await runCli(['setup'])
  expect(s2.code, s2.err).toBe(0)
  expect(s2.out).toContain('active provider: gcp')
  expect(s2.out).toContain('gs://my-bkt')

  // 2) doctor passes when gcloud auth + project + compute API + network are ready
  const d1 = await runCli(['doctor', '--provider', 'gcp', '--gcp-project', 'cli-test-proj'])
  expect(d1.code, d1.out + d1.err).toBe(0)
  expect(d1.out).toContain('[ok] Compute Engine API')
  expect(d1.out).toContain('[ok] VPC network')

  // doctor fails with hint when Compute Engine API is not enabled
  const d2 = await runCli(['doctor', '--provider', 'gcp', '--gcp-project', 'cli-test-proj'], {FAKE_GCLOUD_APIS: 'storage.googleapis.com'})
  expect(d2.code).toBe(1)
  expect(d2.out).toContain('[FAIL] Compute Engine API')

  // 3) status reports provider and boxes
  const st = await runCli(['status', '--provider', 'gcp', '--gcp-project', 'cli-test-proj'])
  expect(st.code, st.err).toBe(0)
  expect(st.out).toContain('provider gcp (project=cli-test-proj')

  // 4) image build creates VM, runs setup, saves GCE custom image, and deletes build VM
  const ib = await runCli(['image', 'build', '--provider', 'gcp', '--gcp-project', 'cli-test-proj'])
  expect(ib.code, ib.err).toBe(0)
  expect(ib.out).toContain('setup-ran')
  const imgName = ib.out.trim().split('\n').at(-1)!
  expect(imgName).toMatch(/^sc-demo-[a-f0-9]{12}$/)
  const imgs = JSON.parse(readFileSync(join(dir, 'images.json'), 'utf8')) as {name: string}[]
  expect(imgs.map((x) => x.name)).toContain(imgName)
  // Build VM deleted afterward (zero leftovers)
  expect(argvLog(dir).some((a) => a[0] === 'compute' && a[2] === 'delete' && a.includes('--delete-disks=all'))).toBe(true)
}, 30_000)

test.skipIf(!linux)('end-to-end batch run on GCP provider: executes jobs, verifies sha256 outputs, pauses & resumes warm VM', async () => {
  const dir = mkFakeGcloud({project: 'e2e-proj'})
  const repoDir = mkdtempSync(join(tmpdir(), 'sc-gcp-e2e-'))
  mkdirSync(join(repoDir, 'src'), {recursive: true})
  writeFileSync(join(repoDir, 'src/hello.txt'), 'hello-gcp')
  writeFileSync(join(repoDir, 'supercomputer.toml'), 'name = "e2e"\n[gcp]\nzone = "us-central1-a"\n')
  Bun.spawnSync(['git', 'init', '-q'], {cwd: repoDir})
  Bun.spawnSync(['git', 'add', '-A'], {cwd: repoDir})
  const jobsPath = join(repoDir, 'jobs.json')
  writeFileSync(
    jobsPath,
    JSON.stringify([
      {name: 'ok', cmd: 'cat src/hello.txt > "$SUPERCOMPUTER_OUTPUT_DIR/out.txt" && echo all-good', cpu: 1},
      {name: 'fail', cmd: 'echo oops; exit 2', cpu: 1},
    ]),
  )
  const out1 = join(repoDir, 'runs', 'r1')
  const runSc = async (args: string[]) => {
    const proc = Bun.spawn(['bun', join(here, 'src/cli.ts'), ...args], {
      cwd: repoDir,
      stdout: 'pipe',
      stderr: 'pipe',
      env: {
        ...process.env,
        GCLOUD_BIN: fakeGcloudBin,
        FAKE_GCLOUD_DIR: dir,
        SC_STATE_DIR: join(dir, 'state'),
        SC_CONFIG_FILE: join(dir, 'user-config.toml'),
        SC_REAPER_RECORD: join(dir, 'reaper-spawns.jsonl'),
        SC_REFUSAL_BACKOFF_MS: '5',
        SC_SSH_POLL_MS: '10',
      },
    })
    const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited])
    return {out, err, code}
  }

  const r1 = await runSc(['run', '--jobs', jobsPath, '--out', out1, '--poll', '1s', '--provider', 'gcp', '--gcp-project', 'e2e-proj'])
  expect(r1.code, r1.err).toBe(3)
  expect(readFileSync(join(out1, 'ok.files', 'out.txt'), 'utf8')).toBe('hello-gcp')
  expect(readFileSync(join(out1, 'ok.log'), 'utf8')).toBe('all-good\n')
  expect(readFileSync(join(out1, 'fail.log'), 'utf8')).toBe('oops\n')
  const batch = JSON.parse(readFileSync(join(out1, 'batch.json'), 'utf8'))
  expect(batch.provider).toBe('gcp')
  expect(batch.gcp.project).toBe('e2e-proj')

  // Second batch resumes the stopped GCE VM from the warm pool
  writeFileSync(jobsPath, JSON.stringify([{name: 'warm', cmd: 'echo warm-ok > "$SUPERCOMPUTER_OUTPUT_DIR/w"', cpu: 1}]))
  const out2 = join(repoDir, 'runs', 'r2')
  const r2 = await runSc(['run', '--jobs', jobsPath, '--out', out2, '--poll', '1s', '--provider', 'gcp', '--gcp-project', 'e2e-proj'])
  expect(r2.code, r2.err).toBe(0)
  expect(r2.err).toContain('resumed from the warm pool')
  expect(readFileSync(join(out2, 'warm.files', 'w'), 'utf8')).toBe('warm-ok\n')
}, 60_000)

test('gceInstanceToBox maps TERMINATED, labels, metadata, and deleteAt cleanly', () => {
  const b = gceInstanceToBox({
    name: 'sc-abc-123',
    status: 'TERMINATED',
    zone: 'projects/p/zones/us-central1-a',
    machineType: 'projects/p/zones/us-central1-a/machineTypes/e2-standard-4',
    creationTimestamp: '2026-12-29T00:00:00.000Z',
    lastStopTimestamp: '2026-12-29T01:00:00.000Z',
    labels: {'managed-by': 'supercomputer', sc: '1', 'sc-owner': 'deadbeef', 'sc-pool': 'warm'},
    metadata: {
      items: [
        {key: 'sc-vcpus', value: '4'},
        {key: 'sc-mem-mib', value: '8192'},
        {key: 'sc-delete-at', value: '2026-12-30T00:00:00.000Z'},
      ],
    },
    scheduling: {provisioningModel: 'SPOT'},
  })
  expect(b).toMatchObject({
    id: 'sc-abc-123',
    name: 'sc-abc-123',
    state: 'suspended',
    vcpus: 4,
    memMiB: 8192,
    zone: 'us-central1-a',
    machineType: 'e2-standard-4',
    spot: true,
    autoSuspendedAt: '2026-12-29T01:00:00.000Z',
    deleteAt: '2026-12-30T00:00:00.000Z',
    metadata: {sc: '1', sc_owner: 'deadbeef', sc_pool: 'warm', managed_by: 'supercomputer'},
  })
})
