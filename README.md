<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/hero-dark.svg">
  <img alt="supercomputer: remote compute orchestrator with a warm pool, bin-packed vCPUs and memory, and formally proven rules" src="assets/hero-light.svg" width="100%">
</picture>
</p>

<p align="center">
  <a href="#install"><img alt="TypeScript on Bun" src="https://img.shields.io/badge/TypeScript-Bun-263fa9?style=flat-square"></a>
  <a href="#the-batch-as-a-proven-rule"><img alt="39 laws proven" src="https://img.shields.io/badge/gdp--wired-39%20laws%20proven-263fa9?style=flat-square"></a>
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-263fa9?style=flat-square"></a>
</p>

A repo's jobs on **Google Cloud Compute Engine** VMs (primary/default provider) — or optionally
[instabox](https://instabox.sh) boxes (`--provider instabox`) — from a laptop that may close at any moment.
TypeScript on Bun. Every decision it makes is a [gdp-wired](https://github.com/monotykamary/gdp-wired) rule, proven,
and that rule is what runs.

```sh
cd your-repo
supercomputer doctor                                 # verify gcloud auth, project, Compute Engine API & network
supercomputer run --jobs jobs.json --out runs/x      # runs on GCE by default (or --provider instabox)
```

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/run-dark.svg">
  <img alt="supercomputer run: warm box resumed, 3 jobs packed and passed with sha256-verified outputs" src="assets/run-light.svg" width="100%">
</picture>
</p>

`supercomputer --skill` prints the agents' guide ([SKILL.md](SKILL.md)): the jobs file, results, exit codes, sizes,
GPUs, images, caches, GCS sync, and `supercomputer.toml`.

## Providers: Google Cloud (default) & Instabox (optional)

Supercomputer uses a clean compute provider abstraction (`src/provider.ts`):

- **Google Cloud Compute Engine (`gcp`, primary/default when `gcloud` is configured)**:
  - **Zero hardcoded project IDs**: resolves project from `--gcp-project` / `--project`,
    `SUPERCOMPUTER_GCP_PROJECT` / `GCP_PROJECT` / `GOOGLE_CLOUD_PROJECT`, `[gcp] project` in `supercomputer.toml`,
    `~/.config/supercomputer/config.toml`, or `gcloud config get-value project`.
  - **Machine type & GPU mapping**: maps `small`..`2xlarge` (`2x4`..`32x64`) onto GCE standard machine types
    (`e2-standard-2`..`e2-standard-32`, or configurable `n2`/`n2d`/`c3` via `--machine-family`), plus GPU tiers
    (`t4` -> `n1-standard-*` + `nvidia-tesla-t4`, `l4` -> `g2-standard-*`, `a100` -> `a2-highgpu-*`,
    `a100-80gb` -> `a2-ultragpu-*`, `h100` -> `a3-highgpu-*`). Supports `--spot` Spot VMs and configurable `--zone` / `--region`.
  - **SSH / IAP transport & zero-setup sync**: executes remote commands with base64 framing and an exact exit sentinel
    over `gcloud compute ssh` (with automatic IAP tunneling for private VMs or `--iap`), syncs trees and outputs
    directly over `gcloud compute scp`, and optionally accelerates tree caching via a GCS bucket (`--gcs-bucket` /
    `[gcp] bucket`). Also includes `supercomputer ssh`, `supercomputer logs [--follow]`, and
    `supercomputer forward BOX LOCAL[:REMOTE]`.
  - **Billing-leak protection (4 layers)**:
    1. Clear GCE labels (`managed-by=supercomputer`, `sc=1`, `sc-owner`, `sc-pool`, `sc-auto-stop`, `sc-ttl`, `sc-delete-at`) and `--boot-disk-auto-delete` / `--delete-disks=all` so disks never orphan.
    2. In-VM idle auto-stop watchdog (`--auto-stop`, default `15m`) powers the VM off cleanly once no jobs or SSH sessions are active.
    3. GCE server-side backstop (`--max-run-duration=24h --instance-termination-action=DELETE`) deletes any runaway VM even if your laptop never comes back.
    4. Warm-pool stop/start reuse + detached background reaper (`supercomputer reap --until-empty`) cleans up stopped VMs past `--keep` (default `30m`) and expired holds past `--hold-keep` (default `6h`).
- **Instabox (`--provider instabox`, optional secondary)**:
  - Preserved with full backward compatibility (`--provider instabox`, `SUPERCOMPUTER_PROVIDER=instabox`, or
    `provider = "instabox"` in `supercomputer.toml` / `~/.config/supercomputer/config.toml`).

## How it works

There is no controller. A batch is this client, its boxes, and `<out>/batch.json`:

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/flow-dark.svg">
  <img alt="Architecture: repo tree and jobs go through the proven batch rule to detached remote boxes backed by a warm pool, returning sha256-verified results" src="assets/flow-light.svg" width="100%">
</picture>
</p>

- **The tree**: what git tracks (with submodules) plus untracked files git doesn't ignore, less `[gcp]`/`[instabox] ignore`,
  sent once per box as a tarball named by its hash (over SCP by default, or deduplicated through GCS when `--gcs-bucket` is set).
- **A job** runs detached on its box (`setsid`), with its log, exit code and `$SUPERCOMPUTER_OUTPUT_DIR` under
  `~/sc/run/<batch>/<job>` until they are fetched and their sha256 checked. The client only places jobs and polls.
- **Packing**: jobs pack onto a box by vCPUs and memory; a box takes the next queued job that fits once a slot frees.
- **Box sizes**: the size a job's box gets is a proven gdp-wired decision (`src/size.ts`): a size-locked snapshot's
  own size always, else the job's `vm_type`, else the batch `size` when bigger, else the smallest that holds it. A job
  its box can't hold is refused when the batch starts.
- **The warm pool and automatic reaping**: a box with nothing on it that no queued job can use stops/pauses (on GCE,
  `TERMINATED` stops compute billing and keeps only the disk; on Instabox, `suspended`). The next batch resumes a
  stopped/paused box of the same size and image before creating one. `supercomputer reap --keep 30m` deletes stopped
  boxes past their keep; every `run`, `launch` and `reap` that leaves paused or held boxes starts one detached
  background reaper (`supercomputer reap --until-empty`, locked by PID under the state dir) that wakes at the earliest
  expiry and exits when empty. Held boxes whose batch has ended expire after `--hold-keep` (default `6h`): outputs are
  pulled into the batch's recorded `--out` dir first (never re-running a job, and keeping the box if any pull fails),
  then unheld and deleted; a live batch's boxes are never touched.
- **Transport resilience**: calls refused for rate limits or failing in transport (timeout, reset, EOF, 5xx, SSH/IAP
  disconnect, stalled transfer) are retried with exponential backoff when safe to repeat: reads, pushes, idempotent
  creates (reconciled by name and owner label, never leaking), and job launches (atomic claim directory on the box, so
  strict-once work never runs twice).
- **Custom images**: `supercomputer image build [NAME]` provisions a build VM, copies any `data` directories/files,
  runs `setup`, and saves a reusable custom GCE image (or Instabox snapshot) named by its content hash, then deletes
  the build VM.
- **Picking up**: `batch.json` holds the jobs, provider metadata, and log of accepted rule requests.
  `supercomputer batch fetch <out>` after the client died fetches what finished meanwhile, watches what still runs,
  and retries what was lost with its box.

## The batch, as a proven rule

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/laws-dark.svg">
  <img alt="39 laws proven from any valid state with 0 assumptions, 12 broken variants refuted by concrete runs, across 5 compiled rule modules" src="assets/laws-light.svg" width="100%">
</picture>
</p>

`src/batch.ts` is the batch as a gdp-wired rule: its jobs and boxes as maps of records (a job queued, running,
ended, done or lost; a box's size, load, outputs not yet fetched, its kind), and a request for every act: add a job,
open a box, start a job on it, take its exit, take its fetched outputs, retry or drop an attempt, close a box,
finish. `src/engine.ts` runs that rule's compiled machine; `src/run.ts` only does the I/O, asks the rule before each
act and acts only when it accepts. There is no second copy of the decisions. `batch.json` keeps the log of accepted
requests, and picking a batch up replays it through the rule.

Its laws, proven with `proveSteps(batch, laws, stepLaws, {from: 'any'})` (proven and checked by the kernel, nothing
assumed), in about 3 seconds:

| Law | |
|---|---|
| live boxes stay within the cap, and count the open boxes | `--max-boxes` |
| no box runs past its vCPUs, or its memory | packing |
| attempts stay within their budget; strict-once work is tried at most once | retries |
| a group's members run on different boxes; a timing box runs one job in its life | `distinct_vm_group`, `--timing` |
| a closed box holds nothing | nothing is lost by pausing or deleting |
| the batch passes only with nothing left to run or fetch, and no job failed or lost | exit 0 |
| an answer is never taken back; a lost job stays lost; a verdict is final | step laws |
| a job is tried again only with an attempt left | step law |
| with peers (no controller), work is never left with no box open: the last box is replaced, never just closed | `launch` |

```sh
bun install
bun run laws    # the laws proven, every bug refuted, the builders cross-checked
bun test        # that, the engine, GCP provider & mocked gcloud lifecycle/reaper/CLI tests, and Instabox stand-in tests
bun run check   # types
```

## With no controller at all (experimental)

```sh
supercomputer launch --jobs jobs.json --ledger OWNER/REPO       # prints OWNER/REPO#BATCH; this machine may go
supercomputer batch fetch --ledger OWNER/REPO#BATCH --out runs/x
```

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/peers-dark.svg">
  <img alt="Controller-less peers: laptop launches and disconnects, autonomous remote peer boxes coordinate through an append-only CAS ledger with the same proven batch rule" src="assets/peers-light.svg" width="100%">
</picture>
</p>

The batch's log lives on a branch `sc/<batch>` of a GitHub repo (`src/ledger.ts`). Every box runs `supercomputer peer`
(`src/peer.ts`): it replays the log through the batch rule and appends what the rule accepts with GitHub's
`createCommitOnBranch` and its `expectedHeadOid`, so of two appends at one point exactly one lands.

## Install & Setup

```sh
./install.sh            # this checkout's commit into ~/.local/share/supercomputer/installs, ~/.local/bin/supercomputer
```

**Google Cloud (primary/default):**
```sh
gcloud auth login
gcloud config set project YOUR_GCP_PROJECT   # or export SUPERCOMPUTER_GCP_PROJECT=YOUR_GCP_PROJECT
supercomputer setup --zone us-central1-a     # optional user defaults in ~/.config/supercomputer/config.toml
supercomputer doctor                         # verify auth, Compute Engine API, VPC network, and optional GCS bucket
```

**Instabox (optional secondary):**
```sh
instabox login                               # or export INSTABOX_API_KEY=...
supercomputer status --provider instabox
```

**From the Python supercomputer (0.1).** 1.0 replaces it: boat, Modal, the treadmill and RunPod are gone, and so are
`--backend`, `--class` and the `[boat]`, `[modal]`, `[treadmill]`, `[gpu]` and `[runpod]` sections (refused, not
ignored). `uv tool uninstall supercomputer`, then install as above.
