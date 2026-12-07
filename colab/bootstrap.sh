#!/usr/bin/env bash
# Idempotent bootstrap for a Google Colab High-RAM CPU runtime running openai-math.
#
# Run on the runtime over `ssh -A` (via `colab/launch.py bootstrap`):
#   REPO_URL=git@github.com:org/openai-math.git \
#   MAXTAC_URL=git+ssh://git@github.com/org/maxtac.git@<sha> \
#   bash bootstrap.sh [--skip-lean-bootstrap]
set -euo pipefail

skip_lean_bootstrap=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-lean-bootstrap) skip_lean_bootstrap=1; shift ;;
    -h|--help)
      sed -n '2,9p' "$0"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

WORKDIR="${WORKDIR:-/content}"
REPO_DIR="${REPO_DIR:-$WORKDIR/openai-math}"
VENV_DIR="${VENV_DIR:-$WORKDIR/.venv-maxtac}"
LEAN_TOOLCHAIN="${LEAN_TOOLCHAIN:-leanprover/lean4:v4.34.1}"

export GLIBC_TUNABLES="${GLIBC_TUNABLES:-glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1}"
export PATH="$HOME/.elan/bin:$HOME/.local/bin:$PATH"

echo "[1/5] Checking system packages..."
if ! command -v git >/dev/null || ! command -v curl >/dev/null || ! command -v zstd >/dev/null || ! command -v jq >/dev/null || ! command -v tmux >/dev/null || ! command -v cmake >/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq curl git zstd jq tmux cmake ninja-build build-essential ca-certificates
fi

mkdir -p "$HOME/.ssh"
ssh-keyscan -H github.com >> "$HOME/.ssh/known_hosts" 2>/dev/null || true

echo "[2/5] Installing uv and elan ($LEAN_TOOLCHAIN)..."
if ! command -v uv >/dev/null; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
if ! command -v elan >/dev/null; then
  curl -sSf https://raw.githubusercontent.com/leanprover/elan/master/elan-init.sh \
    | sh -s -- -y --default-toolchain "$LEAN_TOOLCHAIN"
else
  elan toolchain install "$LEAN_TOOLCHAIN"
  elan default "$LEAN_TOOLCHAIN"
fi
lean --version
uv --version

echo "[3/5] Syncing openai-math checkout..."
mkdir -p "$WORKDIR"
if [[ ! -d "$REPO_DIR/.git" ]]; then
  : "${REPO_URL:?Set REPO_URL (e.g. git@github.com:org/openai-math.git) to clone}"
  git clone --depth 1 "$REPO_URL" "$REPO_DIR"
else
  git -C "$REPO_DIR" pull --ff-only
fi
if [[ -n "${REPO_REF:-}" ]]; then
  git -C "$REPO_DIR" fetch --depth 1 origin "$REPO_REF"
  git -C "$REPO_DIR" checkout FETCH_HEAD
fi

echo "[4/5] Installing maxtac and building Lean REPL..."
if [[ ! -d "$VENV_DIR" ]]; then
  uv venv --python 3.12 "$VENV_DIR"
fi
if [[ -n "${MAXTAC_URL:-}" ]]; then
  uv pip install --python "$VENV_DIR/bin/python" "$MAXTAC_URL"
  "$VENV_DIR/bin/python" -m maxtac.build
else
  echo "  MAXTAC_URL not set; skipping maxtac install."
fi

if (( skip_lean_bootstrap == 0 )); then
  echo "[5/5] Bootstrapping Lean dependencies and Mathlib cache..."
  "$REPO_DIR/scripts/bootstrap_lean.sh"
else
  echo "[5/5] Skipping scripts/bootstrap_lean.sh (--skip-lean-bootstrap)."
fi

echo "Bootstrap complete. Python: $VENV_DIR/bin/python | Repo: $REPO_DIR"
