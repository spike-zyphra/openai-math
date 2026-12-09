# Google Colab Launch Scripts

Portable scripts for provisioning, bootstrapping, and running `openai-math`
Lean extraction on Google Colab CPU, GPU, and TPU runtimes via
`google-colab-cli`.

## Prerequisites

- Install `google-colab-cli`: `uv tool install google-colab-cli`
- Authenticate once with `colab usage`.
- Have an SSH key loaded in your local SSH agent for `ssh -A` private repo
  clones (pass `-i <path>` if your key is not `~/.ssh/id_ed25519`).

## Verified Runtime Shapes & Allocation Wait Times

Measured live across two Colab Pro+ accounts (each capped at `3` concurrent
sessions; a 4th request returns `HTTP 412 Precondition Failed`):

| shape                | flag                      | vCPU | CPU model        |    RAM |   disk | burn rate   | vCPU/CU | observed wait / status     |
| -------------------- | ------------------------- | ---: | ---------------- | -----: | -----: | ----------: | ------: | -------------------------- |
| CPU (`--high-mem`)   | `--high-mem`              |    8 | Intel Xeon 2.2G  | 51 GiB | 243 GB |  0.26 CU/hr |    30.8 | `2.5–3.7s` (19/19 ok)      |
| TPU `v5e-1`          | `--tpu V5E1`              |   24 | AMD EPYC 7B13    | 47 GiB | 242 GB |  3.43 CU/hr |     7.0 | `~35–70s` (3/4 ok; 1x 503) |
| GPU `L4`             | `--gpu L4`                |   12 | Intel Xeon 2.2G  | 53 GiB | 253 GB |  2.73 CU/hr |     4.4 | `3.6–43.6s` (2/2 ok)       |
| GPU `A100` (hm)      | `--gpu A100 --high-mem`   |   12 | Intel Xeon 2.2G  | 167 GiB| 253 GB | 13.10 CU/hr |     0.9 | `30.2s` (1/2 ok; 1x 503)   |
| GPU `G4`             | `--gpu G4`                |    — | unavailable      |      — |      — |           — |       — | `HTTP 503` (~30s)          |
| GPU `H100`           | `--gpu H100`              |    — | unavailable      |      — |      — |           — |       — | `HTTP 503` (~30s)          |
| TPU `v6e-1`          | `--tpu V6E1`              |    — | unavailable      |      — |      — |           — |       — | timeout (`>120s`, 4x fail) |

### Sizing & Provisioning Notes

- **Best CPU throughput per CU**: Lean compilation and `maxtac` extraction are
  CPU- and RAM-bound. TPU `v5e-1` provides `3x` the vCPUs of High-RAM CPU (on
  faster AMD EPYC 7B13 cores) and `2x` the vCPUs of `L4`/`A100` at `3.43 CU/hr`.
  At least two concurrent `v5e-1` runtimes work on one account.
- **Avoid short allocation timeouts on TPUs**: `v5e-1` takes `~35–70s` to
  allocate. Export `COLAB_CLI_REQUEST_TIMEOUT=120` before `colab new --tpu V5E1`.
  Interrupting a slow allocation can leave an untracked `[?]` assignment on the
  backend; check `colab sessions` and release it with `colab stop -s <endpoint>`.
- **Recommended concurrency flags**:
  - CPU (`--high-mem`): `--concurrency 8 --extra-args "--build-jobs 4"`
  - GPU `L4`: `--concurrency 12 --extra-args "--build-jobs 4"`
  - TPU `v5e-1`: `--concurrency 20 --extra-args "--build-jobs 5"`
- **Multi-account sharding**: Larger shapes do not raise the 3-session cap per
  account. To span multiple accounts without duplicate work, mint `N`-way
  disjoint manifests (`--all-workers N`, e.g. `6` across two 3-slot accounts).

## 1. Provision Worker(s)

```bash
# High-RAM CPU (lowest CU cost, 8 vCPU each):
uv run colab/launch.py up --prefix oai --workers 3 --high-mem

# TPU v5e-1 (3x vCPU throughput, 24 AMD EPYC vCPU each):
COLAB_CLI_REQUEST_TIMEOUT=120 uv run colab/launch.py up --prefix oai --workers 3 --tpu V5E1
```

## 2. Bootstrap Each Worker

```bash
uv run colab/launch.py bootstrap oai-1 \
  --repo-url <openai-math-git-url> \
  --maxtac-url <maxtac-pip-url>
```

Pass `--presigned-manifest <path>` (minted locally via `scripts/presign_b2.py`)
to restore `lake-deps.tar.zst` directly from B2 instead of running
`lake exe cache get`.

## 3. Run the Extraction Suite

Launch a resumable LPT-sharded slice inside `tmux` on each worker:

```bash
uv run colab/launch.py run-suite oai-1 --worker-index 1/3 --concurrency 8
```

For lazy per-subject `.olean` pulling (`--skip-build` on cache hit, automatic
`.olean` pruning between subjects, and per-shard B2 uploads without placing
`B2_API_KEY` on Colab), mint manifests locally and pass `--presigned-manifest`:

```bash
uv run scripts/presign_b2.py \
  --bucket "$B2_BUCKET" --shards-index /path/to/shards.txt \
  --mode extract --all-workers 3 --out-dir /tmp/colab-manifests

uv run colab/launch.py run-suite oai-1 \
  --presigned-manifest /tmp/colab-manifests/manifest-1of3.json \
  --concurrency 8
```

Pass `--probe` to run `scripts/probe_suite.py`, or `--build-only` to run only
`lake build`.

## 4. Inspect, Sync, and Tear Down

```bash
uv run colab/launch.py ls
uv run colab/launch.py ssh oai-1
uv run colab/launch.py sync oai-1 oai-2 --dest ./out
uv run colab/launch.py down oai-1 oai-2 oai-3
```
