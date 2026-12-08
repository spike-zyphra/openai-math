# Google Colab CPU Launch Scripts

Portable scripts for provisioning, bootstrapping, and running `openai-math`
Lean extraction on Google Colab High-RAM CPU runtimes via `google-colab-cli`.

## Prerequisites

- Install `google-colab-cli`: `uv tool install google-colab-cli`
- Authenticate once with `colab usage`.
- Have an SSH key loaded in your local SSH agent for `ssh -A` private repo
  clones (pass `-i <path>` if your key is not `~/.ssh/id_ed25519`).

## Verified High-RAM CPU Specs

| shape                | vCPU |    RAM | disk   | burn rate  |
| -------------------- | ---: | -----: | -----: | ---------: |
| CPU (`--high-mem`)   |    8 | 50 GiB | 226 GB | 0.26 CU/hr |

## 1. Provision Worker(s)

```bash
uv run colab/launch.py up --prefix oai --workers 3 --high-mem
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
