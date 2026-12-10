#!/usr/bin/env bash
# Shared runner for the `openai-math` Lean build / extraction suite across
# RunPod and Colab workers. Supports LPT sharding, `--build-only`, presigned
# B2 per-subject `.olean` caching (`--presigned-manifest`), per-shard GCS/dir
# sync, and an underutilization watchdog.
#
# Usage:
#   scripts/run_suite.sh [--probe] [--build-only] [--concurrency N] \
#     [--timeout SEC] [--shard-size N] [--build-batch-size N] \
#     [--worker-index I/N] [--out DIR] [--presigned-manifest PATH] \
#     [--sync-dir DIR] [--sync-gcs gs://bucket/prefix] [--sync-interval SEC] \
#     [--idle-kill-minutes N] [--idle-cpu-pct PCT] [--max-runtime-hours H] \
#     [--extra-args "..."]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
maxtac_python="${MAXTAC_PYTHON:-}"
probe_mode=0
build_only=0
concurrency=""
timeout_sec=180
shard_size=250
build_batch_size=250
worker_spec=""
out_dir=""
presigned_manifest=""
sync_dir=""
sync_gcs=""
sync_interval=300
idle_kill_minutes="${DEFAULT_IDLE_KILL_MINUTES:-0}"
idle_cpu_pct=5
max_runtime_hours="${DEFAULT_MAX_RUNTIME_HOURS:-0}"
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
    --presigned-manifest) presigned_manifest="$2"; shift 2 ;;
    --sync-dir) sync_dir="${2%/}"; shift 2 ;;
    --sync-gcs) sync_gcs="${2%/}"; shift 2 ;;
    --sync-interval) sync_interval="$2"; shift 2 ;;
    --idle-kill-minutes) idle_kill_minutes="$2"; shift 2 ;;
    --idle-cpu-pct) idle_cpu_pct="$2"; shift 2 ;;
    --max-runtime-hours) max_runtime_hours="$2"; shift 2 ;;
    --extra-args) extra_args="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,13p' "$0"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

export PATH="$HOME/.elan/bin:$HOME/.local/bin:$PATH"
export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export PYTHONUNBUFFERED=1

# Sample available CPUs BEFORE exporting OMP_NUM_THREADS=1 (GNU nproc honors it).
if [[ -z "$concurrency" ]]; then
  cpus="$(nproc 2>/dev/null || echo 8)"
  max_default="${DEFAULT_MAX_CONCURRENCY:-$cpus}"
  if (( probe_mode == 1 )); then
    concurrency=$(( cpus < 4 ? cpus : 4 ))
  else
    concurrency=$(( cpus < max_default ? cpus : max_default ))
  fi
fi

export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export LEAN_NUM_THREADS=1

# Stdlib helper Python (used for list_shards.py, subject_cache.py, and --build-only).
helper_python="$(command -v python3 || true)"
if [[ -z "$helper_python" ]]; then
  echo "python3 not found on PATH" >&2
  exit 1
fi

if (( build_only == 1 )); then
  runner_python="$helper_python"
else
  if [[ -z "$maxtac_python" || ! -x "$maxtac_python" ]]; then
    echo "MAXTAC_PYTHON not executable: ${maxtac_python:-<unset>}" >&2
    exit 1
  fi
  runner_python="$maxtac_python"
fi

default_out_base="${DEFAULT_OUT_BASE:-$repo_root/out}"
if [[ -z "$out_dir" ]]; then
  if (( probe_mode == 1 )); then
    out_dir="$default_out_base/probe"
  else
    out_dir="$default_out_base/full"
  fi
fi
mkdir -p "$out_dir"

manifest_mode=""
if [[ -n "$presigned_manifest" ]]; then
  if [[ ! -f "$presigned_manifest" ]]; then
    echo "Presigned manifest not found: $presigned_manifest" >&2
    exit 1
  fi
  manifest_mode="$("$helper_python" "$repo_root/scripts/subject_cache.py" mode --manifest "$presigned_manifest")"
  if [[ -z "$worker_spec" ]]; then
    worker_spec="$("$helper_python" "$repo_root/scripts/subject_cache.py" worker-index --manifest "$presigned_manifest")"
  fi
fi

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
  # Prefer cgroup v2 cpu.stat inside containers so a 256-core bare-metal host
  # does not dilute container CPU usage. Reports % of 1 vCPU (100 = 1 full core,
  # 3200 = 32 cores), so even a single-core dependency chain stays >> idle_cpu_pct.
  if [[ -r /sys/fs/cgroup/cpu.stat ]]; then
    local u1 u2 du
    u1="$(awk '/^usage_usec /{print $2}' /sys/fs/cgroup/cpu.stat)"
    sleep 1
    u2="$(awk '/^usage_usec /{print $2}' /sys/fs/cgroup/cpu.stat)"
    du=$((u2 - u1))
    echo $(( du > 0 ? du / 10000 : 0 ))
    return
  fi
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
child_pid=""
watchdog_pid=""
sync_bg_pid=""
timeout_pid=""

kill_active_child() {
  if [[ -n "$child_pid" ]]; then
    pkill -TERM -P "$child_pid" 2>/dev/null || true
    kill -TERM "$child_pid" 2>/dev/null || true
    sleep 3
    pkill -KILL -P "$child_pid" 2>/dev/null || true
    kill -KILL "$child_pid" 2>/dev/null || true
    child_pid=""
  fi
}

on_term() {
  kill_active_child
  exit 124
}

cleanup() {
  kill_active_child
  if [[ -n "$timeout_pid" ]]; then
    pkill -TERM -P "$timeout_pid" 2>/dev/null || true
    kill "$timeout_pid" 2>/dev/null || true
  fi
  if [[ -n "$watchdog_pid" ]]; then
    pkill -TERM -P "$watchdog_pid" 2>/dev/null || true
    kill "$watchdog_pid" 2>/dev/null || true
  fi
  if [[ -n "$sync_bg_pid" ]]; then
    pkill -TERM -P "$sync_bg_pid" 2>/dev/null || true
    kill "$sync_bg_pid" 2>/dev/null || true
  fi
}
trap on_term TERM
trap cleanup EXIT

max_runtime_sec="$("$helper_python" -c "h=float('$max_runtime_hours'); print(int(h*3600) if h > 0 else 0)")"
if (( max_runtime_sec > 0 )); then
  (
    sleep "$max_runtime_sec"
    if kill -0 "$main_pid" 2>/dev/null; then
      echo "[timeout] max runtime (${max_runtime_hours}h) reached; flushing and stopping runner." >&2
      date -u +"%Y-%m-%dT%H:%M:%SZ max_runtime_reached (${max_runtime_hours}h)" > "$out_dir/.max_runtime_reached"
      sync_up_dir "$out_dir" ""
      kill -TERM "$main_pid" 2>/dev/null || true
    fi
  ) &
  timeout_pid="$!"
fi

if (( idle_kill_minutes > 0 )) && [[ -r /sys/fs/cgroup/cpu.stat || -r /proc/stat ]]; then
  (
    idle_mins=0
    olean_dir="$repo_root/lean/.lake/build/lib/lean/OAI"
    while kill -0 "$main_pid" 2>/dev/null; do
      sleep 59
      pct="$(cpu_busy_pct)"
      recent="$(find "$out_dir" -type f -mmin -1 2>/dev/null | head -n 1 || true)"
      if [[ -z "$recent" && -d "$olean_dir" ]]; then
        recent="$(find "$olean_dir" -type f -mmin -1 2>/dev/null | head -n 1 || true)"
      fi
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
  "$runner_python" "$repo_root/scripts/probe_suite.py" \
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
  "$helper_python" "$repo_root/scripts/list_shards.py" \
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

if [[ -n "$presigned_manifest" ]]; then
  mapfile -t assigned_shards < <(
    "$helper_python" "$repo_root/scripts/subject_cache.py" list-shards \
      --manifest "$presigned_manifest" \
      --shards-dir "$shards_dir"
  )
else
  whole_flag=()
  if (( build_only == 1 )); then
    whole_flag=(--whole-subjects)
  fi
  mapfile -t assigned_shards < <(
    "$helper_python" "$repo_root/scripts/list_shards.py" \
      --shards-index "$shards_dir/shards.txt" \
      --select-worker "$worker_idx/$worker_total" \
      "${whole_flag[@]}"
  )
fi

assigned_total="${#assigned_shards[@]}"
echo "[run_suite] Suite: $total total shards ($assigned_total assigned to worker $worker_idx/$worker_total), concurrency=$concurrency, timeout=${timeout_sec}s, build_only=$build_only, manifest=${presigned_manifest:-none} (${manifest_mode:-n/a}), sync_dir=${sync_dir:-none}, sync_gcs=${sync_gcs:-none}, idle_kill=${idle_kill_minutes}m, max_runtime=${max_runtime_hours}h"

pushed_file="$out_dir/pushed-subjects.txt"
ran=0
failed=0
cur_subject=""
subject_prepared=0
subject_failed=0
subject_skip_build=0

prepare_subject() {
  local subj="$1"
  subject_skip_build=0
  if [[ -n "$presigned_manifest" ]] && (( build_only == 0 )) && [[ "$manifest_mode" == "extract" || "$manifest_mode" == "both" ]]; then
    if [[ -f "$out_dir/.pulled-$subj" ]]; then
      subject_skip_build=1
      return
    fi
    local rc=0
    "$helper_python" "$repo_root/scripts/subject_cache.py" pull-subject \
      --lean-dir "$repo_root/lean" \
      --subject "$subj" \
      --manifest "$presigned_manifest" || rc=$?
    if (( rc == 0 )); then
      touch "$out_dir/.pulled-$subj"
      subject_skip_build=1
      return
    elif (( rc == 2 || rc == 3 )); then
      echo "[run_suite] Cache miss for $subj; checking partial cache before local lake build."
    else
      echo "[run_suite] WARNING: pull-subject for $subj failed (rc=$rc); falling back to local lake build." >&2
    fi
  fi
  if [[ -n "$presigned_manifest" ]] && [[ ! -f "$out_dir/.pulled-partial-$subj" ]]; then
    local prc=0
    "$helper_python" "$repo_root/scripts/subject_cache.py" pull-partial \
      --lean-dir "$repo_root/lean" \
      --subject "$subj" \
      --manifest "$presigned_manifest" || prc=$?
    if (( prc == 0 )); then
      touch "$out_dir/.pulled-partial-$subj"
    elif (( prc != 2 && prc != 3 )); then
      echo "[run_suite] WARNING: pull-partial for $subj failed (rc=$prc); continuing with local lake build." >&2
    fi
  fi
}

finish_subject() {
  local subj="$1"
  local subj_failed="$2"
  if [[ -z "$subj" ]]; then
    return
  fi

  if [[ -n "$presigned_manifest" ]] && [[ "$manifest_mode" == "build" || "$manifest_mode" == "both" ]]; then
    local already=0
    if "$helper_python" "$repo_root/scripts/subject_cache.py" is-cached \
      --subject "$subj" --manifest "$presigned_manifest" 2>/dev/null; then
      already=1
    elif [[ -f "$pushed_file" ]] && grep -Fxq "$subj" "$pushed_file"; then
      already=1
    fi
    if (( already == 0 )); then
      if (( subj_failed > 0 )); then
        echo "[run_suite] WARNING: skipping push-subject for $subj ($subj_failed shard failures)." >&2
      elif [[ -d "$repo_root/lean/.lake/build/lib/lean/OAI/$subj" ]]; then
        if "$helper_python" "$repo_root/scripts/subject_cache.py" push-subject \
          --lean-dir "$repo_root/lean" \
          --subject "$subj" \
          --manifest "$presigned_manifest"; then
          echo "$subj" >> "$pushed_file"
        else
          echo "[run_suite] WARNING: push-subject failed for $subj" >&2
          failed=$((failed + 1))
        fi
      fi
    fi
  fi

  local ir_dir="$repo_root/lean/.lake/build/ir/OAI/$subj"
  if [[ -d "$ir_dir" ]]; then
    echo "[run_suite] Pruning .setup.json and shrinking .c IR for completed subject $subj"
    find "$ir_dir" -name '*.setup.json' -delete 2>/dev/null || true
    # Keep 0-byte .c stubs + .c.hash intact so Lake continues replaying cached
    # .oleans if later subjects import this subject.
    "$helper_python" "$repo_root/scripts/subject_cache.py" hydrate-c-stubs \
      --lean-dir "$repo_root/lean" --truncate-c || true
  fi

  # Extract-only workers pull self-contained subject tarballs, so pruning
  # completed subject .oleans keeps disk bounded. In `both` mode, prune only
  # once disk usage crosses 70% so cross-subject imports stay warm when room exists.
  if [[ -n "$presigned_manifest" ]] && (( build_only == 0 )); then
    local should_prune=0
    if [[ "$manifest_mode" == "extract" ]]; then
      should_prune=1
    elif [[ "$manifest_mode" == "both" ]]; then
      local use_pct
      use_pct="$(df -P "$repo_root/lean" 2>/dev/null | awk 'NR==2 {gsub("%","",$5); print $5}' || echo 0)"
      if (( use_pct >= 70 )); then
        should_prune=1
      fi
    fi
    if (( should_prune == 1 )); then
      "$helper_python" "$repo_root/scripts/subject_cache.py" prune-oleans \
        --lean-dir "$repo_root/lean" \
        --subject "$subj"
      rm -f "$out_dir/.pulled-$subj"
    fi
  fi
}

for i in "${!assigned_shards[@]}"; do
  shard="${assigned_shards[$i]}"
  shard_name="$(basename "$shard" .jsonl)"
  subject="${shard_name#shard-*-}"

  if [[ "$subject" != "$cur_subject" ]]; then
    finish_subject "$cur_subject" "$subject_failed"
    cur_subject="$subject"
    subject_prepared=0
    subject_failed=0
    subject_skip_build=0
  fi

  if [[ -n "$presigned_manifest" ]]; then
    if (( build_only == 1 )); then
      if "$helper_python" "$repo_root/scripts/subject_cache.py" is-cached \
        --subject "$subject" --manifest "$presigned_manifest" 2>/dev/null; then
        echo "[run_suite] ($((i + 1))/$assigned_total) Skipping cached subject $shard_name"
        continue
      fi
      if [[ -f "$pushed_file" ]] && grep -Fxq "$subject" "$pushed_file"; then
        echo "[run_suite] ($((i + 1))/$assigned_total) Skipping pushed subject $shard_name"
        continue
      fi
    else
      if "$helper_python" "$repo_root/scripts/subject_cache.py" is-extracted \
        --shard-name "$shard_name" --manifest "$presigned_manifest" 2>/dev/null; then
        echo "[run_suite] ($((i + 1))/$assigned_total) Skipping already-extracted $shard_name"
        continue
      fi
    fi
  fi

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

  if (( subject_prepared == 0 )); then
    prepare_subject "$subject"
    subject_prepared=1
  fi

  ran=$((ran + 1))
  mode_flags=()
  if (( build_only == 1 )); then
    mode_flags+=(--build-only)
  elif (( subject_skip_build == 1 )); then
    mode_flags+=(--skip-build)
  fi

  echo "[run_suite] ($((i + 1))/$assigned_total) Running $shard_name -> $shard_out (build_only=$build_only, skip_build=$subject_skip_build)"
  # Run in background + wait so SIGTERM traps (max-runtime / idle watchdog)
  # interrupt an active shard immediately instead of queuing until shard exit.
  # shellcheck disable=SC2086
  "$runner_python" "$repo_root/scripts/extract_shard.py" \
    --lean-dir "$repo_root/lean" \
    --shard "$shard" \
    --out "$shard_out" \
    --concurrency "$concurrency" \
    --timeout "$timeout_sec" \
    --build-batch-size "$build_batch_size" \
    --failed-build-cache "$out_dir/.failed-build-modules.json" \
    --resume \
    "${mode_flags[@]}" \
    $extra_args &
  child_pid="$!"
  shard_rc=0
  wait "$child_pid" || shard_rc=$?
  child_pid=""
  if (( shard_rc == 0 )); then
    if [[ -n "$presigned_manifest" ]] && (( build_only == 0 )) && [[ "$manifest_mode" == "extract" || "$manifest_mode" == "both" ]]; then
      if ! "$helper_python" "$repo_root/scripts/subject_cache.py" push-shard \
        --shard-out "$shard_out" \
        --shard-name "$shard_name" \
        --manifest "$presigned_manifest"; then
        echo "[run_suite] WARNING: push-shard failed for $shard_name" >&2
        failed=$((failed + 1))
        subject_failed=$((subject_failed + 1))
      fi
    fi
  else
    echo "[run_suite] WARNING: shard $shard_name exited non-zero; continuing." >&2
    failed=$((failed + 1))
    subject_failed=$((subject_failed + 1))
  fi
  # Lake writes a ~5.9 MB `.setup.json` per module that is never read once its
  # `.olean` is built (`lake build --no-build` stays up-to-date without it).
  # Prune after each shard so large subjects (e.g. Analysis, 29k files) never
  # exhaust container disk mid-subject.
  if [[ -d "$repo_root/lean/.lake/build/ir/OAI" ]]; then
    find "$repo_root/lean/.lake/build/ir/OAI" -name '*.setup.json' -delete 2>/dev/null || true
  fi
  sync_up_dir "$shard_out" "$shard_name"
done

finish_subject "$cur_subject" "$subject_failed"

date -u +"%Y-%m-%dT%H:%M:%SZ done ran=$ran failed=$failed" > "$out_dir/worker-${worker_idx}of${worker_total}.done"
sync_up_dir "$out_dir" ""
echo "[run_suite] Done: processed $ran shards ($failed non-zero exits). Outputs in $out_dir"
if (( failed > 0 )); then
  exit 1
fi
