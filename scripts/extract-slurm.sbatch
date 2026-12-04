#!/usr/bin/env bash
# Portable Slurm array job to extract `openai/math` Lean proof records by shard.
#
# Required environment variables:
#   REPO             Path to this checkout (with `scripts/bootstrap_lean.sh` run)
#   MAXTAC_PYTHON    Python interpreter with `maxtac` installed
#   SHARDS_FILE      Path to `shards.txt` produced by `scripts/list_shards.py`
#   OUT_DIR          Output directory (one subdir per shard)
#
# Optional environment variables:
#   CONCURRENCY      Lean workers per task (default: 16)
#   TIMEOUT          Per-file extraction timeout in seconds (default: 180)
#   BUILD_BATCH_SIZE Modules per `lake build` invocation (default: 16)
#   EXTRA_ARGS       Extra flags for `scripts/extract_shard.py` (e.g. "--replay --resume")
#
# Example:
#   N=$(wc -l < shards/shards.txt)
#   sbatch --array=1-"$N"%8 --export=ALL,REPO=...,MAXTAC_PYTHON=...,SHARDS_FILE=...,OUT_DIR=... \
#     scripts/extract-slurm.sbatch
#SBATCH --job-name=oai-math-extract
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=32
#SBATCH --mem=128G
#SBATCH --time=12:00:00
set -euo pipefail

: "${REPO:?Set REPO to the openai-math checkout path}"
: "${MAXTAC_PYTHON:?Set MAXTAC_PYTHON to a Python executable with maxtac installed}"
: "${SHARDS_FILE:?Set SHARDS_FILE to shards.txt from list_shards.py}"
: "${OUT_DIR:?Set OUT_DIR to the extraction output root}"
: "${SLURM_ARRAY_TASK_ID:?Submit as a Slurm array job (--array=1-N)}"

export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export LEAN_NUM_THREADS=1
export PYTHONUNBUFFERED=1

shard="$(sed -n "${SLURM_ARRAY_TASK_ID}p" "$SHARDS_FILE")"
if [[ -z "$shard" ]]; then
  echo "No shard at line $SLURM_ARRAY_TASK_ID in $SHARDS_FILE" >&2
  exit 1
fi

shard_name="$(basename "$shard" .jsonl)"
mkdir -p "$OUT_DIR/$shard_name"

# shellcheck disable=SC2086
exec "$MAXTAC_PYTHON" "$REPO/scripts/extract_shard.py" \
  --lean-dir "$REPO/lean" \
  --shard "$shard" \
  --out "$OUT_DIR/$shard_name" \
  --concurrency "${CONCURRENCY:-16}" \
  --timeout "${TIMEOUT:-180}" \
  --build-batch-size "${BUILD_BATCH_SIZE:-16}" \
  ${EXTRA_ARGS:-}
