# RunPod CPU Launch Scripts

Portable scripts for pricing, provisioning, bootstrapping, and orchestrating
RunPod x86_64 CPU pods for `openai-math` Lean builds and `maxtac` extraction.

## Prerequisites

- Export `RUNPOD_CPU_API_KEY` (or `RUNPOD_API_KEY`) in your local shell.
- For presigned Backblaze B2 caching, export `B2_API_KEY="<keyId> <appKey>"`
  and `B2_BUCKET=<bucket>` locally. Cloud pods never receive `B2_API_KEY`; the
  local orchestrator mints object-scoped, time-limited S3 SigV4 presigned URLs.
- Configure an SSH key in your local `ssh-agent` so `ssh -A` can clone private
  repos without placing keys on pods.
- Local `uv` (scripts declare PEP 723 dependencies).

## 1. Check Live CPU Pricing

```bash
uv run runpod/pricing.py
```

Recommended instance shapes:

| instanceId     | vCPU |   RAM | max disk | typical role                             |
| -------------- | ---: | ----: | -------: | ---------------------------------------- |
| `cpu3c-32-64`  |   32 |  64GB |   160 GB | `--skip-build` extraction (2 GB/vCPU)    |
| `cpu3g-16-64`  |   16 |  64GB |   160 GB | medium shard build / extraction          |
| `cpu3g-32-128` |   32 | 128GB |   320 GB | procedural `lake build` fleet (4 GB/vCPU)|
| `cpu5g-32-128` |   32 | 128GB |   480 GB | faster single-core Lean elaboration      |

## 2. Presigned-B2 Procedural Build Fleet

`runpod/fleet.py` partitions unbuilt subjects across `N` pods via LPT
bin-packing (`--whole-subjects`), mints one presigned manifest per pod,
bootstraps pods from `lake-deps.tar.zst` (skipping `maxtac` on `--mode build`),
uploads a self-contained `<Subject>.tar.zst` (including transitive `OAI.*`
imports) after each subject completes, and prunes `.c` IR between subjects.

Preview the LPT balance without creating pods:

```bash
uv run runpod/fleet.py plan \
  --workers 6 --mode build \
  --bucket "$B2_BUCKET" \
  --shards-index /path/to/shards.txt
```

Launch the build fleet (defaults to a 12-hour hard max runtime via
`--max-runtime-hours 12`):

```bash
uv run runpod/fleet.py up \
  --name oai-build --workers 6 --mode build \
  --max-runtime-hours 12 \
  --bucket "$B2_BUCKET" \
  --shards-index /path/to/shards.txt \
  --repo-url <openai-math-git-url> \
  --repo-ref <branch-or-sha>
```

Monitor progress, live B2 counts, and auto-terminate finished pods (or all pods
once the fleet's `deadline_at` passes):

```bash
uv run runpod/fleet.py status \
  --state ~/.cache/openai-math/fleet-oai-build.json \
  --stop-done
```

Tear down all remaining pods:

```bash
uv run runpod/fleet.py down --state ~/.cache/openai-math/fleet-oai-build.json
```

To run a `--skip-build` extraction fleet against cached subjects, pass
`--mode extract --maxtac-url <maxtac-pip-url>` (defaults to `cpu3c`, 80 GB
disk). Extraction workers lazily pull `<Subject>.tar.zst`, extract with
`--skip-build`, upload `<shard>.tar.zst`, and prune subject `.olean`s after
each subject finishes.

## 3. Single-Pod Commands

```bash
uv run runpod/pod.py up --name oai-math --flavor cpu3g --vcpu 32 --disk-gb 120
uv run runpod/pod.py ls
uv run runpod/pod.py ssh <pod_id> --exec
uv run runpod/pod.py down <pod_id>
```

Bootstrap and run manually on a single pod:

```bash
ssh -A root@<ip> -p <port> \
  "REPO_URL=<openai-math-git-url> MAXTAC_URL=<maxtac-pip-url> bash -s" \
  < runpod/bootstrap_pod.sh

tmux new -s extract \
  "/workspace/openai-math/runpod/run_suite.sh --concurrency 16 --out /workspace/out/full 2>&1 | tee /workspace/out/full.log"
```
