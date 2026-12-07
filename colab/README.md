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
uv run colab/launch.py up --prefix oai --workers 4 --high-mem
```

## 2. Bootstrap Each Worker

```bash
uv run colab/launch.py bootstrap oai-1 \
  --repo-url <openai-math-git-url> \
  --maxtac-url <maxtac-pip-url>
```

## 3. Run the Full Extraction Suite (or Probe)

Launch a resumable sharded slice inside `tmux` on each worker:

```bash
uv run colab/launch.py run-suite oai-1 --worker-index 1/4 --concurrency 4
```

Pass `--probe` to run `scripts/probe_suite.py` instead of the full suite.

## 4. Inspect and Tear Down

```bash
uv run colab/launch.py ls
uv run colab/launch.py ssh oai-1
uv run colab/launch.py down oai-1 oai-2 oai-3 oai-4
```
