# RunPod CPU Launch Scripts

Portable scripts for pricing, provisioning, bootstrapping, and tearing down
RunPod x86_64 CPU pods for `openai-math` Lean extraction.

## Prerequisites

- Export `RUNPOD_CPU_API_KEY` (or `RUNPOD_API_KEY`) in your local shell.
- Configure an SSH public key on your RunPod account so `ssh -A root@<ip> -p
  <port>` works with agent forwarding for private repo clones.
- Local `uv` or Python 3.12+ (scripts use stdlib only).

## 1. Check Live CPU Pricing

```bash
uv run runpod/pricing.py
```

Recommended instance IDs for `maxtac` extraction (Linux x86_64 uses `preload`
COW-shared Mathlib memory):

| instanceId    | vCPU |   RAM | max disk | typical role                         |
| ------------- | ---: | ----: | -------: | ------------------------------------ |
| `cpu3c-8-16`  |    8 | 16 GB |    80 GB | smoke tests                          |
| `cpu3g-16-64` |   16 | 64 GB |   160 GB | medium shard extraction              |
| `cpu3g-32-128`|   32 | 128GB |   320 GB | full shard extraction (16–24 workers)|
| `cpu5g-32-128`|   32 | 128GB |   480 GB | faster single-core Lean elaboration  |

## 2. Launch a CPU Pod

```bash
uv run runpod/pod.py up \
  --name oai-math-extract \
  --flavor cpu3g \
  --vcpu 32 \
  --disk-gb 200
```

`pod.py up` injects your SSH public key (from `--pubkey`, `ssh-add -L`, or
`~/.ssh/id_*.pub`), waits until direct SSH port 22 accepts connections, and
prints the `ssh -A` command.

## 3. Bootstrap the Pod

Copy and run `bootstrap_pod.sh` over `ssh -A` (supplying your repo URLs):

```bash
ssh -A root@<ip> -p <port> \
  "REPO_URL=<openai-math-git-url> MAXTAC_URL=<maxtac-pip-url> bash -s" \
  < runpod/bootstrap_pod.sh
```

Then run `scripts/list_shards.py` and `scripts/extract_shard.py` inside a `tmux`
session on the pod with `MAXTAC_PYTHON=/workspace/.venv-maxtac/bin/python`.

## 4. Run the Extraction Suite

Run the full resumable extraction suite inside `tmux` on the pod:

```bash
tmux new -s extract \
  "/workspace/openai-math/runpod/run_suite.sh --concurrency 16 --out /workspace/out/full 2>&1 | tee /workspace/out/full.log"
```

To split the full suite across `N` pods, pass `--worker-index I/N` (1-based) on
each pod. To run the stratified 30-subject smoke probe first, pass `--probe`.

## 5. List and Terminate Pods

```bash
uv run runpod/pod.py ls
uv run runpod/pod.py down <pod_id>
```

Always terminate pods once outputs are copied off.
