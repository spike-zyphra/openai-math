#!/usr/bin/env bash
# Bootstrap the `lean/` workspace in openai/math:
#   1. Exports GLIBC_TUNABLES recommended by lean/README.md to avoid mmap exhaustion.
#   2. Checks Linux vm.max_map_count and warns if it is low.
#   3. Runs `lake update` so lakefile.lean fetches deps and applies all 28
#      patches/*-lean4341.patch compatibility patches.
#   4. Fetches prebuilt Mathlib oleans via `lake exe cache get`.
#   5. Optionally builds one or more Lake targets (e.g. `OAI.ModelTheory`).
#
# Usage:
#   scripts/bootstrap_lean.sh [--skip-update] [--skip-cache] [TARGET ...]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
lean_dir="$repo_root/lean"

skip_update=0
skip_cache=0
targets=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-update) skip_update=1; shift ;;
    --skip-cache)  skip_cache=1; shift ;;
    -h|--help)
      sed -n '2,12p' "$0"
      exit 0
      ;;
    *) targets+=("$1"); shift ;;
  esac
done

export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-1}"

if [[ -r /proc/sys/vm/max_map_count ]]; then
  map_count="$(cat /proc/sys/vm/max_map_count)"
  if (( map_count < 262144 )); then
    echo "WARNING: vm.max_map_count=$map_count (< 262144). Large builds may fail." >&2
    echo "         Raise with: sudo sysctl -w vm.max_map_count=1048576" >&2
  fi
fi

cd "$lean_dir"

if (( skip_update == 0 )); then
  echo "[bootstrap] Running lake update (fetches deps + applies patches/*-lean4341.patch)..."
  lake update
fi

if (( skip_cache == 0 )); then
  echo "[bootstrap] Fetching prebuilt Mathlib oleans..."
  lake exe cache get
fi

for target in "${targets[@]}"; do
  echo "[bootstrap] Building target: $target"
  lake build "$target"
done

echo "[bootstrap] Done."
