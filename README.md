<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/hero-dark.svg">
  <img alt="supercomputer: remote compute orchestrator with a warm pool, bin-packed vCPUs and memory, and formally proven rules" src="assets/hero-light.svg" width="100%">
</picture>
</p>

<p align="center">
  <a href="#install"><img alt="TypeScript on Bun" src="https://img.shields.io/badge/TypeScript-Bun-2563eb?style=flat-square"></a>
  <a href="#the-batch-as-a-proven-rule"><img alt="39 laws proven" src="https://img.shields.io/badge/gdp--wired-39%20laws%20proven-059669?style=flat-square"></a>
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-2563eb?style=flat-square"></a>
</p>

A repo's jobs on [instabox](https://instabox.sh) boxes, from a laptop that may close at any moment. TypeScript on
Bun. Every decision it makes is a [gdp-wired](https://github.com/monotykamary/gdp-wired) rule, proven, and that rule
is what runs.

```sh
cd your-repo
supercomputer run --jobs jobs.json --out runs/x
```

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/run-dark.svg">
  <img alt="supercomputer run: warm box resumed, 3 jobs packed and passed with sha256-verified outputs" src="assets/run-light.svg" width="100%">
</picture>
</p>

`supercomputer --skill` prints the agents' guide ([SKILL.md](SKILL.md)): the jobs file, results, exit codes, sizes,
GPUs, images, caches and `supercomputer.toml`.

## How it works

There is no controller. A batch is this client, its boxes, and `<out>/batch.json`:

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/flow-dark.svg">
  <img alt="Architecture: repo tree and jobs go through the proven batch rule to detached remote boxes backed by a warm pool, returning sha256-verified results" src="assets/flow-light.svg" width="100%">
</picture>
</p>

- **The tree**: what git tracks (with submodules) plus untracked files git doesn't ignore, less `[instabox] ignore`,
  sent once per box as a tarball named by its hash.
- **A job** runs detached on its box (`setsid`), with its log, exit code and `$SUPERCOMPUTER_OUTPUT_DIR` under
  `~/sc/run/<batch>/<job>` until they are fetched and their sha256 checked. The client only places jobs and polls.
- **Packing**: jobs pack onto a box by vCPUs and memory; a box takes the next queued job that fits once a slot frees.
- **Box sizes**: the size a job's box gets is a proven gdp-wired decision (`src/size.ts`): a size-locked snapshot's
  own size always, else the job's `vm_type`, else `[instabox] size` when bigger, else the smallest that holds it. A job
  its box can't hold is refused when the batch starts, never lost when instabox refuses the box.
- **The warm pool and automatic reaping**: a box with nothing on it that no queued job can use pauses (it then costs
  only its disk). The next batch resumes a paused box of the same size and image in seconds before it creates one.
  `supercomputer reap --keep 30m` deletes paused boxes past their keep; every `run`, `launch` and `reap` that leaves
  paused or held boxes starts one detached background reaper (`supercomputer reap --until-empty`, locked by PID under
  the state dir) that wakes at the earliest expiry and exits when empty. Held boxes whose batch has ended expire after
  `--hold-keep` (default `6h`): outputs are pulled into the batch's recorded `--out` dir first (never re-running a job,
  and keeping the box if any pull fails), then unheld and deleted; a live batch's boxes are never touched. Every box is
  created with `--delete-after 24h` as a server-side backstop, and the pool never resumes or places a job on a box whose
  remaining lifetime is shorter than its timeout plus a 10-minute margin.
- **instabox failing**: a call refused for load or failing in transport (a timeout, a reset, an EOF, a gateway 5xx, a
  stalled transfer) is made again for about five minutes when it is safe to repeat: reads, pushes, creates (under an
  idempotency key, reconciled by name) and the launch (idempotent: the job claims its start on the box once). It
  never costs an attempt, so strict-once holds: a job never runs twice.
- **Images**: the repo's (`[instabox] setup`, saved by `supercomputer image build`), and named ones a job picks with
  `"image"`. A named image with its own `setup` and `data` is built on the repo's: `image build NAME` copies each local
  file or folder of `data` to its path on the box, runs the setup, and saves the snapshot under a name that hashes them.
- **Picking up**: `batch.json` holds the jobs and the log of requests the batch rule accepted. `supercomputer batch fetch <out>` after the client died
  fetches what finished meanwhile, watches what still runs, and tries again what was lost with its box.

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

`BUGS` in `src/batch.ts` are the bugs these laws rule out, each a variant of the same rule (a box opened past the cap,
jobs packed by vCPUs alone, an answer retried, strict-once work tried twice, a box closed with outputs on it, a group
twice on a box, a batch passed with a failure), and every one is refuted by a run from the start. `crossCheck`
compares the builders' callbacks with the proven expressions on concrete runs. The warm pool's decisions (delete an
unheld paused box only past its keep; pull then delete an expired held box only past hold-keep; never touch a live
batch's box; never reuse a box near its delete-after deadline) are gdp-wired decisions in `src/pool.ts`, proven the
same way.

```sh
bun install
bun run laws    # the laws proven, every bug refuted, the builders cross-checked
bun test        # that, the engine, jobs files and config, and the runner end to end on a stand-in instabox (Linux)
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
`createCommitOnBranch` and its `expectedHeadOid`, so of two appends at one point exactly one lands (GitHub's REST ref
update takes non-fast-forwards, so it is not used). Whatever the boxes do at once, the log is one run of the rule, and
its laws hold of it. Boxes report their own exits, store each job's log and outputs in the ledger with its answer,
start the queued jobs that fit on them, find other boxes gone (their attempts retried), open boxes for work none can
take, and go when nothing is left for them. What an idle box does (finish, stay to watch the others, hand its slot on,
close) is a proven gdp-wired decision (`src/idle.ts`), and the rule's `peers` mode keeps the last box while work is
left. Boxes get the GitHub token and an instabox key as instabox proxy Secrets (`SC_LEDGER_TOKEN`, `SC_INSTABOX_KEY`):
placeholders in the box, the real values sent only to api.github.com and api.instabox.sh.

What is not proven: that a box is alive. A box is found gone only when instabox says so, five minutes after it was
claimed at the earliest; a box that is up but whose peer is stuck holds its jobs until `delete-after` (6 h).

## Install

```sh
./install.sh            # this checkout's commit into ~/.local/share/supercomputer/installs, ~/.local/bin/supercomputer
```

It needs `bun` and a signed-in `instabox` (`instabox login`, or `INSTABOX_API_KEY`).

**From the Python supercomputer (0.1).** 1.0 replaces it: boat, Modal, the treadmill and RunPod are gone, and so are
`--backend`, `--class` and the `[boat]`, `[modal]`, `[treadmill]`, `[gpu]` and `[runpod]` sections (refused, not
ignored). `uv tool uninstall supercomputer`, then install as above. `uv tool install git+https://github.com/monotykamary/supercomputer`
now installs only a pointer here; the Python version stays at `git+https://github.com/monotykamary/supercomputer@v0.1.0-python`.
