#!/usr/bin/env python3
"""Extract Lean-checked `maxtac` ProofRecords for one `openai/math` shard.

Runs inside a Python environment with `maxtac` installed (e.g. a zetaproof venv).
Builds only the modules in the shard (in small batches to respect Linux
`vm.max_map_count`), then invokes `maxtac.records.prepare_file` concurrently
with bounded `LeanPools`.

Usage:
  python scripts/extract_shard.py \\
    --shard shards/shard-00000-ModelTheory.jsonl \\
    --out out/shard-00000 \\
    --concurrency 8 --timeout 180
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import time
from pathlib import Path

from maxtac import build
from maxtac.lean_runtime import LeanConfig, LeanPools
from maxtac.project import LeanProject, Repository
from maxtac.records import prepare_file

DEFAULT_REPO_URL = "https://github.com/openai/math.git"


def git_rev(repo_root: Path) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo_root), "rev-parse", "HEAD"], text=True
    ).strip()


def build_modules(lean_dir: Path, modules: list[str], batch_size: int) -> None:
    """Compile shard modules in small `lake build` batches to avoid mmap limits."""
    env = dict(os.environ)
    env.setdefault("GLIBC_TUNABLES", "glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1")
    env.setdefault("LEAN_NUM_THREADS", "1")
    for start in range(0, len(modules), batch_size):
        batch = modules[start : start + batch_size]
        subprocess.run(["lake", "build", *batch], cwd=lean_dir, env=env, check=True)


async def extract_all(
    lean_dir: Path,
    entries: list[dict[str, str]],
    out_dir: Path,
    *,
    repo_url: str,
    commit: str,
    concurrency: int,
    timeout: float,
    replay: bool,
    resume: bool,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    records_path = out_dir / "records.jsonl"
    failures_path = out_dir / "failures.jsonl"
    summary_path = out_dir / "summary.json"

    done_paths: set[str] = set()
    if resume and records_path.exists():
        for line in records_path.read_text().splitlines():
            if line.strip():
                done_paths.add(json.loads(line)["path"])

    pending = [e for e in entries if e["path"] not in done_paths]
    identity = LeanProject(
        repository=Repository(url=repo_url, revision=commit),
        subdirectory="lean",
        cache_get=True,
    )
    lean_cfg = LeanConfig(
        backend="preload",
        workers_per_gpu=1,
        children_per_worker=concurrency,
        project=identity,
    )
    repl = build.repl_path()
    pools = LeanPools()
    sem = asyncio.Semaphore(concurrency)
    ok_count = len(done_paths)
    fail_count = 0
    t0 = time.monotonic()

    mode = "a" if resume else "w"
    with records_path.open(mode) as rec_out, failures_path.open(mode) as fail_out:

        async def one(entry: dict[str, str]) -> None:
            nonlocal ok_count, fail_count
            rel_path = entry["path"]
            module_name = entry["module"]
            async with sem:
                try:
                    async with asyncio.timeout(timeout):
                        record = await prepare_file(
                            lean_dir / rel_path,
                            package=lean_dir,
                            identity=identity,
                            module_name=module_name,
                            commit=commit,
                            project=lean_dir,
                            repl=repl,
                            options={"autoImplicit": False},
                            timeout=timeout,
                            pools=pools,
                            lean=lean_cfg,
                            replay=replay,
                            allow_unproved=False,
                        )
                    rec_out.write(record.model_dump_json() + "\n")
                    rec_out.flush()
                    ok_count += 1
                except BaseException as exc:
                    if isinstance(exc, asyncio.CancelledError):
                        raise
                    fail_out.write(
                        json.dumps(
                            {
                                "path": rel_path,
                                "module": module_name,
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )
                        + "\n"
                    )
                    fail_out.flush()
                    fail_count += 1

        try:
            await asyncio.gather(*(one(e) for e in pending))
        finally:
            await pools.aclose()

    elapsed = time.monotonic() - t0
    summary = {
        "total": len(entries),
        "extracted": ok_count,
        "failed": fail_count,
        "seconds": round(elapsed, 2),
        "commit": commit,
    }
    summary_path.write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary), flush=True)


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean-dir", type=Path, default=repo_root / "lean")
    parser.add_argument(
        "--shard", type=Path, required=True, help="Shard JSONL from list_shards.py"
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="Output directory for JSONL + summary"
    )
    parser.add_argument("--repo-url", default=DEFAULT_REPO_URL)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--build-batch-size", type=int, default=16)
    parser.add_argument(
        "--skip-build", action="store_true", help="Skip `lake build` before extraction"
    )
    parser.add_argument(
        "--replay", action="store_true", help="Enable tactic replay during extraction"
    )
    parser.add_argument(
        "--resume", action="store_true", help="Skip paths already in records.jsonl"
    )
    parser.add_argument(
        "--limit", type=int, default=None, help="Extract only the first N files"
    )
    args = parser.parse_args()

    os.environ.setdefault(
        "GLIBC_TUNABLES", "glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1"
    )
    os.environ.setdefault("LEAN_NUM_THREADS", "1")
    os.environ.setdefault("OMP_NUM_THREADS", "1")

    entries = [
        json.loads(line) for line in args.shard.read_text().splitlines() if line.strip()
    ]
    if args.limit is not None:
        entries = entries[: args.limit]

    if not args.skip_build and entries:
        build_modules(
            args.lean_dir, [e["module"] for e in entries], args.build_batch_size
        )

    commit = git_rev(repo_root)
    asyncio.run(
        extract_all(
            args.lean_dir,
            entries,
            args.out,
            repo_url=args.repo_url,
            commit=commit,
            concurrency=args.concurrency,
            timeout=args.timeout,
            replay=args.replay,
            resume=args.resume,
        )
    )


if __name__ == "__main__":
    main()
