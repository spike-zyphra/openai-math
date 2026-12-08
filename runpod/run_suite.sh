#!/usr/bin/env bash
# Thin RunPod wrapper around `scripts/run_suite.sh`.
#
# Usage (on the pod, ideally inside tmux):
#   runpod/run_suite.sh [--probe] [--build-only] [--concurrency N] \
#     [--timeout SEC] [--shard-size N] [--build-batch-size N] \
#     [--worker-index I/N] [--out DIR] [--presigned-manifest PATH] \
#     [--extra-args "..."]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export MAXTAC_PYTHON="${MAXTAC_PYTHON:-/workspace/.venv-maxtac/bin/python}"
export DEFAULT_OUT_BASE="${DEFAULT_OUT_BASE:-/workspace/out}"
export DEFAULT_MAX_CONCURRENCY="${DEFAULT_MAX_CONCURRENCY:-16}"
export DEFAULT_IDLE_KILL_MINUTES="${DEFAULT_IDLE_KILL_MINUTES:-0}"

exec "$repo_root/scripts/run_suite.sh" "$@"
