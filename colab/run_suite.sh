#!/usr/bin/env bash
# Thin Google Colab wrapper around `scripts/run_suite.sh`.
#
# Usage:
#   colab/run_suite.sh [--probe] [--build-only] [--concurrency N] \
#     [--timeout SEC] [--shard-size N] [--build-batch-size N] \
#     [--worker-index I/N] [--out DIR] [--presigned-manifest PATH] \
#     [--sync-dir DIR] [--sync-gcs gs://bucket/prefix] [--sync-interval SEC] \
#     [--idle-kill-minutes N] [--idle-cpu-pct PCT] [--extra-args "..."]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="/tools/google-cloud-sdk/bin:$PATH"
export MAXTAC_PYTHON="${MAXTAC_PYTHON:-/content/.venv-maxtac/bin/python}"
export DEFAULT_OUT_BASE="${DEFAULT_OUT_BASE:-/content/out}"
export DEFAULT_IDLE_KILL_MINUTES="${DEFAULT_IDLE_KILL_MINUTES:-15}"

exec "$repo_root/scripts/run_suite.sh" "$@"
