# Lean Theorem Extraction Infrastructure (`openai/math`)

Portable scripts for bootstrapping and extracting `maxtac` proof records from
`lean/OAI` (~189k `.lean` files, `leanprover/lean4:v4.34.1`).

## Prerequisites

- **Toolchain:** `elan` with `leanprover/lean4:v4.34.1` (exact match to
  `lean/lean-toolchain` and `maxtac`).
- **Python environment:** Python 3.12+ with `maxtac` installed (for
  `scripts/extract_shard.py`).
- **Linux `mmap` limit:** Compiling large portions of `lean/OAI` can hit Linux's
  default `vm.max_map_count`. Raise it when possible
  (`sudo sysctl -w vm.max_map_count=1048576`). All scripts export
  `GLIBC_TUNABLES=glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1` per
  `lean/README.md`.
- **Sizing:** `lean/` pulls 35+ third-party Lake repos and applies 28
  compatibility patches (`lean/patches/*-lean4341.patch`). Use a high-RAM Linux
  host (64–128+ GiB RAM per worker) for full extraction.

## 1. Bootstrap Dependencies and Patches

Run once per checkout before building or extracting:

```bash
scripts/bootstrap_lean.sh
```

This runs `lake update` (triggering `lean/lakefile.lean`'s `post_update` hook to
apply all 28 `patches/*-lean4341.patch` patches) and `lake exe cache get` to
fetch prebuilt Mathlib `.olean`s. Pass a target (e.g. `OAI.ModelTheory`) to
smoke-test a single subject library.

## 2. Partition into Shards

```bash
python3 scripts/list_shards.py --out shards/ --shard-size 250
```

Add `--mathlib-only` to isolate files whose direct imports are Mathlib/OAI/Lean
core only, or `--subject ModelTheory` (repeatable) to target specific subjects.

## 3. Extract a Single Shard Locally

```bash
"$MAXTAC_PYTHON" scripts/extract_shard.py \
  --shard shards/shard-00000-ModelTheory.jsonl \
  --out out/shard-00000 \
  --concurrency 8 --timeout 180 --resume
```

Each shard writes `records.jsonl`, `failures.jsonl`, and `summary.json`.

## 4. Extract All Shards via Slurm Array

```bash
N=$(wc -l < shards/shards.txt)
sbatch --array=1-"$N"%8 \
  --export=ALL,REPO="$PWD",MAXTAC_PYTHON=/path/to/python,SHARDS_FILE="$PWD/shards/shards.txt",OUT_DIR="$PWD/out" \
  scripts/extract-slurm.sbatch
```
