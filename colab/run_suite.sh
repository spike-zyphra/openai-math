#!/usr/bin/env bash
# Run the full `openai-math` Lean extraction suite (or stratified probe) on a
# bootstrapped Google Colab runtime, with optional per-shard GCS sync and an
# underutilization auto-kill watchdog.
#
# Usage:
#   colab/run_suite.sh [--probe] [--concurrency N] [--timeout SEC] \
#     [--shard-size N] [--worker-index I/N] [--out DIR] \
#     [--sync-gcs gs://bucket/prefix] [--sync-interval SEC] \
#     [--idle-kill-minutes N] [--idle-cpu-pct PCT] [--extra-args "..."]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
maxtac_python="${MAXTAC_PYTHON:-/content/.venv-maxtac/bin/python}"
probe_mode=0
build_only=0
concurrency=""
timeout_sec=180
shard_size=250
build_batch_size=250
worker_spec=""
out_dir=""
sync_dir=""
sync_gcs=""
sync_interval=300
idle_kill_minutes=15
idle_cpu_pct=5
extra_args=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --probe) probe_mode=1; shift ;;
    --build-only) build_only=1; shift ;;
    --concurrency) concurrency="$2"; shift 2 ;;
    --timeout) timeout_sec="$2"; shift 2 ;;
    --shard-size) shard_size="$2"; shift 2 ;;
    --build-batch-size) build_batch_size="$2"; shift 2 ;;
    --worker-index) worker_spec="$2"; shift 2 ;;
    --out) out_dir="$2"; shift 2 ;;
    --sync-dir) sync_dir="${2%/}"; shift 2 ;;
    --sync-gcs) sync_gcs="${2%/}"; shift 2 ;;
    --sync-interval) sync_interval="$2"; shift 2 ;;
    --idle-kill-minutes) idle_kill_minutes="$2"; shift 2 ;;
    --idle-cpu-pct) idle_cpu_pct="$2"; shift 2 ;;
    --extra-args) extra_args="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,11p' "$0"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ ! -x "$maxtac_python" ]]; then
  echo "MAXTAC_PYTHON not executable: $maxtac_python" >&2
  exit 1
fi

export PATH="/tools/google-cloud-sdk/bin:$HOME/.elan/bin:$HOME/.local/bin:$PATH"
export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export LEAN_NUM_THREADS=1
export PYTHONUNBUFFERED=1

if [[ -z "$concurrency" ]]; then
  concurrency="$(nproc 2>/dev/null || echo 8)"
fi

if [[ -z "$out_dir" ]]; then
  if (( probe_mode == 1 )); then
    out_dir="/content/out/probe"
  else
    out_dir="/content/out/full"
  fi
fi
mkdir -p "$out_dir"

sync_up_dir() {
  local src="$1"
  local rel="${2:-}"
  if [[ -n "$sync_dir" ]] && [[ -d "$src" ]]; then
    local target="${sync_dir}${rel:+/$rel}"
    mkdir -p "$target"
    rsync -a "$src/" "$target/" || echo "[sync] WARNING: rsync $src -> $target failed" >&2
  fi
  if [[ -n "$sync_gcs" ]] && [[ -d "$src" ]]; then
    local target="${sync_gcs}${rel:+/$rel}"
    gsutil -q -m rsync -r "$src" "$target" || echo "[sync] WARNING: gsutil rsync $src -> $target failed" >&2
  fi
}

sync_down_dir() {
  local rel="$1"
  local dst="$2"
  if [[ -n "$sync_dir" ]]; then
    local src="${sync_dir}${rel:+/$rel}"
    if [[ -d "$src" ]]; then
      mkdir -p "$dst"
      rsync -a "$src/" "$dst/" 2>/dev/null || true
    fi
  fi
  if [[ -n "$sync_gcs" ]]; then
    local src="${sync_gcs}${rel:+/$rel}"
    mkdir -p "$dst"
    gsutil -q -m rsync -r "$src" "$dst" 2>/dev/null || true
  fi
}

sample_cpu_pct() {
  awk '/^cpu /{u=$2+$3+$4; t=$2+$3+$4+$5+$6+$7+$8; print u, t}' /proc/stat
}

cpu_busy_pct() {
  local u1 t1 u2 t2 dt du
  read -r u1 t1 < <(sample_cpu_pct)
  sleep 1
  read -r u2 t2 < <(sample_cpu_pct)
  dt=$((t2 - t1))
  du=$((u2 - u1))
  if (( dt <= 0 )); then
    echo 0
  else
    echo $(( (100 * du) / dt ))
  fi
}

main_pid="$$"
watchdog_pid=""
sync_bg_pid=""

cleanup() {
  if [[ -n "$watchdog_pid" ]]; then
    kill "$watchdog_pid" 2>/dev/null || true
  fi
  if [[ -n "$sync_bg_pid" ]]; then
    kill "$sync_bg_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT

# Underutilization watchdog: if CPU stays < idle_cpu_pct AND no output files
# change for idle_kill_minutes consecutive minutes, flush to GCS and exit.
if (( idle_kill_minutes > 0 )); then
  (
    idle_mins=0
    while kill -0 "$main_pid" 2>/dev/null; do
      sleep 59
      pct="$(cpu_busy_pct)"
      recent="$(find "$out_dir" -type f -mmin -1 2>/dev/null | head -n 1 || true)"
      if (( pct < idle_cpu_pct )) && [[ -z "$recent" ]]; then
        idle_mins=$((idle_mins + 1))
        echo "[watchdog] idle ${idle_mins}/${idle_kill_minutes}m (cpu=${pct}%)" >&2
        if (( idle_mins >= idle_kill_minutes )); then
          echo "[watchdog] underutilized for ${idle_kill_minutes}m; flushing and stopping runner." >&2
          date -u +"%Y-%m-%dT%H:%M:%SZ idle_killed" > "$out_dir/.idle_killed"
          sync_up_dir "$out_dir" ""
          kill -TERM "$main_pid" 2>/dev/null || true
          exit 0
        fi
      else
        idle_mins=0
      fi
    done
  ) &
  watchdog_pid="$!"
fi

# Periodic background sync so even an in-flight shard is checkpointed.
if [[ -n "$sync_dir" || -n "$sync_gcs" ]] && (( sync_interval > 0 )); then
  (
    while kill -0 "$main_pid" 2>/dev/null; do
      sleep "$sync_interval"
      sync_up_dir "$out_dir" ""
    done
  ) &
  sync_bg_pid="$!"
fi

if (( probe_mode == 1 )); then
  echo "[run_suite] Running stratified probe -> $out_dir (concurrency=$concurrency, timeout=${timeout_sec}s)"
  # shellcheck disable=SC2086
  "$maxtac_python" "$repo_root/scripts/probe_suite.py" \
    --lean-dir "$repo_root/lean" \
    --out "$out_dir" \
    --concurrency "$concurrency" \
    --timeout "$timeout_sec" \
    $extra_args
  date -u +"%Y-%m-%dT%H:%M:%SZ done" > "$out_dir/.done"
  sync_up_dir "$out_dir" ""
  exit 0
fi

shards_dir="$out_dir/shards"
if [[ -n "$sync_dir" || -n "$sync_gcs" ]] && [[ ! -f "$shards_dir/shards.txt" ]]; then
  sync_down_dir "shards" "$shards_dir"
fi
if [[ ! -f "$shards_dir/shards.txt" ]]; then
  echo "[run_suite] Generating shards (shard-size=$shard_size) -> $shards_dir"
  "$maxtac_python" "$repo_root/scripts/list_shards.py" \
    --lean-dir "$repo_root/lean" \
    --out "$shards_dir" \
    --shard-size "$shard_size"
  sync_up_dir "$shards_dir" "shards"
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

mapfile -t assigned_shards < <(
  "$maxtac_python" "$repo_root/scripts/list_shards.py" \
    --shards-index "$shards_dir/shards.txt" \
    --select-worker "$worker_idx/$worker_total"
)
assigned_total="${#assigned_shards[@]}"
echo "[run_suite] Full suite: $total total shards ($assigned_total assigned to worker $worker_idx/$worker_total via LPT), concurrency=$concurrency, timeout=${timeout_sec}s, build_only=$build_only, sync_dir=${sync_dir:-none}, sync_gcs=${sync_gcs:-none}, idle_kill=${idle_kill_minutes}m"
ran=0
failed=0
prev_subject=""
for i in "${!assigned_shards[@]}"; do
  shard="${assigned_shards[$i]}"
  shard_name="$(basename "$shard" .jsonl)"
  subject="${shard_name#shard-*-}"
  if [[ -n "$prev_subject" && "$subject" != "$prev_subject" ]]; then
    ir_prev="$repo_root/lean/.lake/build/ir/OAI/$prev_subject"
    if [[ -d "$ir_prev" ]]; then
      echo "[run_suite] Pruning .c IR for completed subject $prev_subject"
      find "$ir_prev" -name '*.c' -delete 2>/dev/null || true
    fi
  fi
  prev_subject="$subject"
  shard_out="$out_dir/$shard_name"
  mkdir -p "$shard_out"
  sync_down_dir "$shard_name" "$shard_out"
  done_marker="$shard_out/summary.json"
  if (( build_only == 1 )); then
    done_marker="$shard_out/build_summary.json"
  fi
  if [[ -f "$done_marker" ]]; then
    echo "[run_suite] ($((i + 1))/$assigned_total) Skipping completed $shard_name"
    continue
  fi
  ran=$((ran + 1))
  build_only_flag=""
  if (( build_only == 1 )); then
    build_only_flag="--build-only"
  fi
  echo "[run_suite] ($((i + 1))/$assigned_total) Running $shard_name -> $shard_out (build_only=$build_only)"
  # shellcheck disable=SC2086
  if ! "$maxtac_python" "$repo_root/scripts/extract_shard.py" \
    --lean-dir "$repo_root/lean" \
    --shard "$shard" \
    --out "$shard_out" \
    --concurrency "$concurrency" \
    --timeout "$timeout_sec" \
    --build-batch-size "$build_batch_size" \
    --resume \
    $build_only_flag \
    $extra_args; then
    echo "[run_suite] WARNING: shard $shard_name exited non-zero; continuing." >&2
    failed=$((failed + 1))
  fi
  sync_up_dir "$shard_out" "$shard_name"
done

date -u +"%Y-%m-%dT%H:%M:%SZ done ran=$ran failed=$failed" > "$out_dir/worker-${worker_idx}of${worker_total}.done"
sync_up_dir "$out_dir" ""
echo "[run_suite] Done: processed $ran shards ($failed non-zero exits). Outputs in $out_dir"
if (( failed > 0 )); then
  exit 1
fi
