#!/usr/bin/env bash
# Run the full `openai-math` Lean extraction suite (or stratified probe) on a
# bootstrapped Google Colab runtime.
#
# Usage:
#   colab/run_suite.sh [--probe] [--concurrency N] [--timeout SEC] \
#     [--shard-size N] [--worker-index I/N] [--out DIR] [--extra-args "..."]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
maxtac_python="${MAXTAC_PYTHON:-/content/.venv-maxtac/bin/python}"
probe_mode=0
concurrency=""
timeout_sec=180
shard_size=250
build_batch_size=16
worker_spec=""
out_dir=""
extra_args=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --probe) probe_mode=1; shift ;;
    --concurrency) concurrency="$2"; shift 2 ;;
    --timeout) timeout_sec="$2"; shift 2 ;;
    --shard-size) shard_size="$2"; shift 2 ;;
    --build-batch-size) build_batch_size="$2"; shift 2 ;;
    --worker-index) worker_spec="$2"; shift 2 ;;
    --out) out_dir="$2"; shift 2 ;;
    --extra-args) extra_args="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,8p' "$0"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ ! -x "$maxtac_python" ]]; then
  echo "MAXTAC_PYTHON not executable: $maxtac_python" >&2
  exit 1
fi

export PATH="$HOME/.elan/bin:$HOME/.local/bin:$PATH"
export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export LEAN_NUM_THREADS=1
export PYTHONUNBUFFERED=1

if [[ -z "$concurrency" ]]; then
  cpus="$(nproc 2>/dev/null || echo 8)"
  concurrency=$(( cpus < 4 ? cpus : 4 ))
fi

if [[ -z "$out_dir" ]]; then
  if (( probe_mode == 1 )); then
    out_dir="/content/out/probe"
  else
    out_dir="/content/out/full"
  fi
fi
mkdir -p "$out_dir"

if (( probe_mode == 1 )); then
  echo "[run_suite] Running stratified probe -> $out_dir (concurrency=$concurrency, timeout=${timeout_sec}s)"
  # shellcheck disable=SC2086
  exec "$maxtac_python" "$repo_root/scripts/probe_suite.py" \
    --lean-dir "$repo_root/lean" \
    --out "$out_dir" \
    --concurrency "$concurrency" \
    --timeout "$timeout_sec" \
    $extra_args
fi

shards_dir="$out_dir/shards"
if [[ ! -f "$shards_dir/shards.txt" ]]; then
  echo "[run_suite] Generating shards (shard-size=$shard_size) -> $shards_dir"
  "$maxtac_python" "$repo_root/scripts/list_shards.py" \
    --lean-dir "$repo_root/lean" \
    --out "$shards_dir" \
    --shard-size "$shard_size"
fi

mapfile -t all_shards < "$shards_dir/shards.txt"
total="${#all_shards[@]}"
if (( total == 0 )); then
  echo "No shards found in $shards_dir/shards.txt" >&2
  exit 1
fi

worker_idx=1
worker_total=1
if [[ -n "$worker_spec" ]]; then
  if [[ ! "$worker_spec" =~ ^([0-9]+)/([0-9]+)$ ]]; then
    echo "--worker-index must be I/N (1-based), got: $worker_spec" >&2
    exit 2
  fi
  worker_idx="${BASH_REMATCH[1]}"
  worker_total="${BASH_REMATCH[2]}"
  if (( worker_idx < 1 || worker_idx > worker_total )); then
    echo "--worker-index out of range: $worker_spec" >&2
    exit 2
  fi
fi

echo "[run_suite] Full suite: $total total shards, worker $worker_idx/$worker_total, concurrency=$concurrency, timeout=${timeout_sec}s"
ran=0
failed=0
for i in "${!all_shards[@]}"; do
  if (( (i % worker_total) + 1 != worker_idx )); then
    continue
  fi
  shard="${all_shards[$i]}"
  shard_name="$(basename "$shard" .jsonl)"
  shard_out="$out_dir/$shard_name"
  mkdir -p "$shard_out"
  ran=$((ran + 1))
  echo "[run_suite] ($((i + 1))/$total) Extracting $shard_name -> $shard_out"
  # shellcheck disable=SC2086
  if ! "$maxtac_python" "$repo_root/scripts/extract_shard.py" \
    --lean-dir "$repo_root/lean" \
    --shard "$shard" \
    --out "$shard_out" \
    --concurrency "$concurrency" \
    --timeout "$timeout_sec" \
    --build-batch-size "$build_batch_size" \
    --resume \
    $extra_args; then
    echo "[run_suite] WARNING: shard $shard_name exited non-zero; continuing." >&2
    failed=$((failed + 1))
  fi
done

echo "[run_suite] Done: processed $ran shards ($failed non-zero exits). Outputs in $out_dir"
if (( failed > 0 )); then
  exit 1
fi
