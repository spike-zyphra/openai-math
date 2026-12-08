#!/usr/bin/env python3
"""Extract Lean-checked `maxtac` ProofRecords for one `openai/math` shard.

Runs inside a Python environment with `maxtac` installed (e.g. a zetaproof venv).
Builds only the modules in the shard (in small batches to respect Linux
`vm.max_map_count`), then extracts `ProofRecord`s using `concurrency` parallel
workers. Each file runs both `source_header_async` and `extract_source` in a
single `LeanProcess` (`send_source_async` loads the file's imports once),
avoiding per-header pool serialization and duplicate Lean startups.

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
import logging
import os
import platform
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from maxtac.project import LeanProject
    from maxtac.records import ProofRecord
    from maxtac.repl_adapter.interaction import LeanProcess

DEFAULT_REPO_URL = "https://github.com/openai/math.git"
logger = logging.getLogger(__name__)


def git_rev(repo_root: Path) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo_root), "rev-parse", "HEAD"], text=True
    ).strip()


def module_olean_path(lean_dir: Path, module: str) -> Path:
    return (
        lean_dir
        / ".lake"
        / "build"
        / "lib"
        / "lean"
        / Path(*module.split(".")).with_suffix(".olean")
    )


def build_modules(
    lean_dir: Path, modules: list[str], batch_size: int
) -> dict[str, str]:
    """Compile shard modules in parallel batches with binary-split fallback.

    Skips modules whose `.olean` already exists on disk (e.g. from a procedural
    cache). Returns `{module: stderr}` for any modules that fail to build.
    """
    missing = [m for m in modules if not module_olean_path(lean_dir, m).exists()]
    if not missing:
        return {}
    env = dict(os.environ)
    env.setdefault("GLIBC_TUNABLES", "glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1")
    # Unset LEAN_NUM_THREADS so Lake's own Lean task scheduler runs parallel jobs.
    env.pop("LEAN_NUM_THREADS", None)
    failed: dict[str, str] = {}

    def _build_batch(batch: list[str]) -> None:
        proc = subprocess.run(
            ["lake", "build", *batch],
            cwd=lean_dir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            return
        if len(batch) == 1:
            failed[batch[0]] = (proc.stderr or proc.stdout).strip()[-1000:]
            return
        mid = len(batch) // 2
        _build_batch(batch[:mid])
        _build_batch(batch[mid:])

    for start in range(0, len(missing), batch_size):
        _build_batch(missing[start : start + batch_size])
    return failed


async def extract_file_with_process(
    path: Path,
    *,
    lean_dir: Path,
    repl: Path,
    process: LeanProcess,
    identity: LeanProject,
    commit: str,
    module_name: str,
    timeout: float,
    replay: bool,
) -> ProofRecord:
    from maxtac.records import (
        ProofRecord,
        ReplayError,
        ReplayProof,
        extract_source,
        replay_proof,
    )
    from maxtac.repl_adapter.interaction import (
        LeanInteractionException,
        LeanRequestTimeout,
    )

    source = path.read_text()
    relative = path.relative_to(lean_dir)
    async with asyncio.timeout(timeout):
        imports = await process.source_header_async(source, timeout=min(timeout, 120.0))
        proofs = await extract_source(
            source,
            repl=repl,
            project=lean_dir,
            module_name=module_name,
            options={"autoImplicit": False},
            timeout=timeout,
            process=process,
            verify=not replay,
        )
        accepted: list[ReplayProof] = []
        for proof in proofs:
            if proof.kind != "tactic":
                continue
            if replay:
                try:
                    await replay_proof(
                        source,
                        proof,
                        repl=repl,
                        project=lean_dir,
                        timeout=timeout,
                        process=process,
                    )
                except (
                    LeanInteractionException,
                    ReplayError,
                    LeanRequestTimeout,
                ) as error:
                    logger.warning("Rejected %s:%s: %s", path, proof.range[0], error)
                    continue
            accepted.append(ReplayProof.model_validate(proof.model_dump()))
    return ProofRecord(
        project=identity,
        commit=commit,
        replayed=replay,
        verified=True,
        path=relative.as_posix(),
        source=source,
        imports=imports,
        proofs=accepted,
    )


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
    rss_hard_limit: int | None,
    build_failures: dict[str, str] | None = None,
) -> None:
    from maxtac import build
    from maxtac.project import LeanProject, Repository
    from maxtac.repl_adapter.interaction import LeanProcess

    out_dir.mkdir(parents=True, exist_ok=True)
    records_path = out_dir / "records.jsonl"
    failures_path = out_dir / "failures.jsonl"
    summary_path = out_dir / "summary.json"

    done_paths: set[str] = set()
    proofs_count = 0
    if resume and records_path.exists():
        for line in records_path.read_text().splitlines():
            if line.strip():
                rec = json.loads(line)
                done_paths.add(rec["path"])
                proofs_count += len(rec.get("proofs", []))

    build_failures = build_failures or {}
    pending = [
        e
        for e in entries
        if e["path"] not in done_paths and e["module"] not in build_failures
    ]
    identity = LeanProject(
        repository=Repository(url=repo_url, revision=commit),
        subdirectory="lean",
        cache_get=True,
    )
    repl = build.repl_path()
    effective_rss_limit = rss_hard_limit if platform.system() == "Linux" else None
    queue: asyncio.Queue[dict[str, str]] = asyncio.Queue()
    for entry in pending:
        queue.put_nowait(entry)

    ok_count = len(done_paths)
    fail_count = 0
    t0 = time.monotonic()

    rec_mode = "a" if resume else "w"
    with (
        records_path.open(rec_mode) as rec_out,
        failures_path.open("w") as fail_out,
    ):
        for entry in entries:
            mod = entry["module"]
            if mod in build_failures and entry["path"] not in done_paths:
                fail_out.write(
                    json.dumps(
                        {
                            "path": entry["path"],
                            "module": mod,
                            "error": f"BuildError: {build_failures[mod]}",
                        }
                    )
                    + "\n"
                )
                fail_out.flush()
                fail_count += 1

        async def worker() -> None:
            nonlocal ok_count, fail_count, proofs_count
            while True:
                try:
                    entry = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                rel_path = entry["path"]
                module_name = entry["module"]
                try:
                    async with LeanProcess(
                        repl,
                        lean_dir,
                        rss_hard_limit=effective_rss_limit,
                    ) as process:
                        record = await extract_file_with_process(
                            lean_dir / rel_path,
                            lean_dir=lean_dir,
                            repl=repl,
                            process=process,
                            identity=identity,
                            commit=commit,
                            module_name=module_name,
                            timeout=timeout,
                            replay=replay,
                        )
                    rec_out.write(record.model_dump_json() + "\n")
                    rec_out.flush()
                    ok_count += 1
                    proofs_count += len(record.proofs)
                except BaseException as exc:
                    task = asyncio.current_task()
                    if isinstance(exc, (KeyboardInterrupt, SystemExit)) or (
                        isinstance(exc, asyncio.CancelledError)
                        and task is not None
                        and task.cancelling() > 0
                    ):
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

        num_workers = min(concurrency, len(pending)) if pending else 0
        await asyncio.gather(*(worker() for _ in range(num_workers)))

    elapsed = time.monotonic() - t0
    summary = {
        "total": len(entries),
        "extracted": ok_count,
        "failed": fail_count,
        "proofs": proofs_count,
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
    parser.add_argument("--build-batch-size", type=int, default=250)
    parser.add_argument(
        "--skip-build", action="store_true", help="Skip `lake build` before extraction"
    )
    parser.add_argument(
        "--build-only",
        action="store_true",
        help="Only run `lake build` for the shard and write build_summary.json",
    )
    parser.add_argument(
        "--replay", action="store_true", help="Enable tactic replay during extraction"
    )
    parser.add_argument(
        "--resume", action="store_true", help="Skip paths already in records.jsonl"
    )
    parser.add_argument(
        "--max-memory-gb",
        type=float,
        default=None,
        help="Optional per-process RLIMIT_AS ceiling in GiB on Linux (default: unlimited)",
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

    build_failures: dict[str, str] = {}
    t_build = time.monotonic()
    if not args.skip_build and entries:
        build_failures = build_modules(
            args.lean_dir, [e["module"] for e in entries], args.build_batch_size
        )
    if args.build_only:
        args.out.mkdir(parents=True, exist_ok=True)
        summary = {
            "total": len(entries),
            "built": len(entries) - len(build_failures),
            "failed": len(build_failures),
            "seconds": round(time.monotonic() - t_build, 2),
        }
        (args.out / "build_summary.json").write_text(
            json.dumps(summary, indent=2) + "\n"
        )
        if build_failures:
            with (args.out / "build_failures.jsonl").open("w") as f:
                for mod, err in build_failures.items():
                    f.write(json.dumps({"module": mod, "error": err}) + "\n")
        print(json.dumps(summary), flush=True)
        return

    rss_hard_limit = (
        int(args.max_memory_gb * 1024**3) if args.max_memory_gb is not None else None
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
            rss_hard_limit=rss_hard_limit,
            build_failures=build_failures,
        )
    )


if __name__ == "__main__":
    main()
