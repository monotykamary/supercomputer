# supercomputer: run a repo's jobs on Google Cloud Compute Engine VMs or Instabox boxes (agents' guide; `supercomputer --skill` prints it)

Run quick work (git, edits, few-second commands) locally and host-only work (Xcode, signing, installed apps)
on the required host, however long it takes. No extra confirmation for routing. Use `supercomputer` for everything else.
Tool: github.com/monotykamary/supercomputer.

**Providers:** Google Cloud Compute Engine (`gcp`) is the primary/default provider when `gcloud` is configured.
Instabox (`--provider instabox`) remains supported as an optional secondary provider.

- **GCP project resolution (never hardcoded):** `--gcp-project` / `--project` -> `SUPERCOMPUTER_GCP_PROJECT` ->
  `GCP_PROJECT` -> `GOOGLE_CLOUD_PROJECT` -> `supercomputer.toml` `[gcp] project` ->
  `~/.config/supercomputer/config.toml` -> `gcloud config get-value project`.
- **Verify setup:** `supercomputer doctor` checks CLI, auth, project, APIs (`compute.googleapis.com`, `iap.googleapis.com`),
  VPC network, and optional GCS bucket. Save user defaults with `supercomputer setup --zone us-central1-a [--spot] [--gcs-bucket B]`.

**Run a jobs file** from any repo (its git root is the tree; `supercomputer.toml` says what the boxes need):

```sh
supercomputer run --jobs jobs.json --out runs/x [--provider gcp|instabox] [--gcp-project P] [--zone us-central1-a] [--spot] [--iap] [--gcs-bucket B] [--max-boxes 50] [--size large] [--timing] [--strict-once] [--env K=V]
```

- **jobs.json**: `[{"name", "cmd", "cwd"?, "cpu"?, "memory"? (MiB), "timeout"? (s), "env"?, "vm_type"?, "gpu"?, "image"?, "distinct_vm_group"?}]`.
  `cmd` runs under bash in `<tree>/<cwd>`. Unsupported keys (`cpu_model`, `backend`, `runtime`) are refused, not ignored.
- **Results**: `<out>/<name>.log`, `<out>/<name>.files/` (what the job wrote to `$SUPERCOMPUTER_OUTPUT_DIR`, sha256
  checked), `<out>/summary.tsv` (name, exit or `lost`, seconds, box), `<out>/batch.json` (the batch, provider, and log).
- **Exit**: 0 only when every job answered 0; 3 when any failed or was lost; 1 on a client error. A nonzero native exit
  is data (a failing test), never retried; only a lost attempt (its box gone) is, up to `--max-attempts` (3).
  Transient API/rate-limit/SSH/IAP/transfer errors are waited out and retried automatically when safe to repeat
  (reads, tree push, idempotent create reconciled by name+owner, and idempotent job launch with an atomic claim dir).
  It never costs an attempt, strict-once included.
- The tree ships without `node_modules`: start a bun job with `bun install --frozen-lockfile && ...`.
- `--timing`: each job alone on a fresh box of its own (one job per box, ever). `--strict-once`: one attempt.
- `"vm_type"`: `small` 2x4, `default` 4x8, `large` 8x16, `xlarge` 16x32, `2xlarge` 32x64 (vCPU x GiB), or `NxM`.
  On GCP, sizes map to `${machine_family}-standard-N` (`e2-standard-2`..`e2-standard-32` by default; configurable via
  `--machine-family n2|n2d|c3`). Unnamed, jobs pack onto boxes by vCPUs and memory.
- `"gpu"`: `"t4"`, `"l4"`, `"a100"`, `"a100-80gb"`, `"h100"` (or `"l4:2"`, `"a100:4"`, etc.):
  On GCP: `t4` -> `n1-standard-*` + `nvidia-tesla-t4`, `l4` -> `g2-standard-*`, `a100` -> `a2-highgpu-*`,
  `h100` -> `a3-highgpu-*` with `--maintenance-policy=TERMINATE`. GPU boxes are deleted (never kept paused) when done.
- `"image": "runner"`: a box of `[gcp.images.runner]` (or `[instabox.images.runner]`). Built with
  `supercomputer image build NAME`.
- **SSH, live logs, and port forwarding:**
  - `supercomputer ssh BOX [-- CMD...]`
  - `supercomputer logs BOX [--batch ID] [--job NAME] [--follow]`
  - `supercomputer forward BOX LOCAL_PORT[:REMOTE_PORT]` (GCE over SSH/IAP)

**Survives this machine going away.** Each job runs detached on its box and keeps its log, exit and outputs there.
Close the laptop mid-batch and the boxes finish their jobs, then stop/pause themselves. Note the `--out` directory,
and pick the batch up later from any checkout of the repo with:

```sh
supercomputer batch fetch runs/x
```

Finished jobs are fetched (not run again), running ones watched where they are, lost ones tried again within their
attempts. `batch.json` remembers the provider and GCP project/zone so `batch fetch` resumes seamlessly.

**Boxes, billing safety, and automatic reaping.**
- On GCE, every VM is tagged with `managed-by=supercomputer`, `sc=1`, `sc-owner`, `sc-pool`, `sc-auto-stop`, `sc-ttl`,
  `sc-delete-at`, created with `--boot-disk-auto-delete` (deleted with `--delete-disks=all`, zero orphan disks),
  protected by an in-VM idle auto-stop watchdog (`--auto-stop`, default `15m`) that powers the VM off cleanly when idle,
  and bounded by GCE's server-side `--max-run-duration=4h --instance-termination-action=DELETE` backstop.
- GCE sizing uses real 4 GiB/vCPU `*-standard-N` tiers (`2x8`, `4x16`, `8x32`, `16x64`, `32x128`) so an 8-vCPU / 16 GiB
  job lands on `*-standard-8` instead of jumping to `*-standard-16`.
- Stopped/paused boxes sit in the warm pool (disk-only cost) and resume in seconds on the next batch.
- `supercomputer status` lists active and warm-pool boxes; `supercomputer reap --keep 15m` deletes stopped boxes past
  their keep AND sweeps stopped boxes of other owners whose hard `sc-delete-at` TTL has already elapsed (proven in
  `src/pool.ts`: running or unexpired boxes of other owners are never touched). Whenever `run`, `launch` or `reap`
  leaves stopped/paused or held boxes behind, it starts one detached background reaper (`supercomputer reap --until-empty`,
  locked by `<state>/reaper.pid`, logged to `<state>/reaper.log`) that sleeps until the earliest keep expiry, pulls
  outputs from expired holds (`--hold-keep`, default `2h`), deletes the boxes, and exits once none remain.

**Sync & optional GCS bucket.**
- Out of the box, workspace trees and job outputs sync over `gcloud compute scp` (SSH/IAP) with zero extra setup.
- Pass `--gcs-bucket my-bucket` (or set `[gcp] bucket = "my-bucket"` / `SUPERCOMPUTER_GCP_BUCKET`) to cache
  content-addressed repo trees in `gs://my-bucket/sc/trees/<hash>.tgz` and pull them over Google's internal network,
  falling back transparently to SCP if unavailable.

**The repo's image and `supercomputer.toml`.** `supercomputer image build` runs `setup` on a fresh VM and saves a
custom GCE image (or Instabox snapshot) named by the script's hash:

```toml
name = "repo"
# provider = "gcp"                     # default when gcloud is configured; or "instabox"

[run]
pre = "export X=1; "                   # before every job's cmd

[gcp]
# project = "..."                      # omit to resolve from env / gcloud config
zone = "us-central1-a"
machine_family = "e2"                  # e2, n2, n2d, c3
spot = false                           # true for Spot VMs
iap = "auto"                           # "auto", true, false
auto_stop = "15m"
# bucket = "my-sc-cache-bucket"        # optional GCS bucket for tree sync
setup = "supercomputer/setup.sh"
# image = "sc-repo-0123456789ab"       # custom GCE image from `supercomputer image build`
size = "large"
path = ["~/.bun/bin"]
env = { A = "1" }
ignore = ["runs/**"]

[gcp.images.bench]                     # "image": "bench": built on the repo's image
setup = "supercomputer/bench.sh"
data = { "/bench" = "data/bench" }

[[cache]]                              # keyed file outputs kept on each box between jobs and batches
name = "olean"
dir = "lean"
modules = ["A", "B"]
inputs = "{m}.lean"
outputs = "{m}.olean"
salt = "leanprover/lean4:v4.34.0"

[[cache]]                              # persistent per-box directory exported via env (e.g. incremental Cargo builds)
name = "cargo"
env = "CARGO_TARGET_DIR"
```

**What it decides is proven, and is what runs.** `src/batch.ts` is the batch as a gdp-wired rule; `src/pool.ts`,
`src/size.ts`, and `src/idle.ts` are proven gdp-wired decisions (`bun run laws`).
