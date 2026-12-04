#!/usr/bin/env python3
"""Extract Lean-checked `maxtac` ProofRecords for one `openai/math` shard.

Runs inside a Python environment with `maxtac` installed (e.g. a zetaproof venv).
Builds only the modules in the shard (in small batches to respect Linux
`vm.max_map_count`), then extracts `ProofRecord`s directly against the local
bootstrapped `lean/` checkout (avoiding `maxtac`'s default full-repo `lake build`
over all 189k `OAI` files).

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
import subprocess
import time
from pathlib import Path

from maxtac import build
from maxtac.project import LeanProject, Repository
from maxtac.records import (
    ProofRecord,
    ReplayError,
    ReplayProof,
    extract_source,
    replay_proof,
    source_header,
)
from maxtac.repl_adapter.interaction import (
    LeanInteractionException,
    LeanProcess,
    LeanRequestTimeout,
)

DEFAULT_REPO_URL = "https://github.com/openai/math.git"
logger = logging.getLogger(__name__)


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


async def extract_file_local(
    path: Path,
    *,
    lean_dir: Path,
    repl: Path,
    identity: LeanProject,
    commit: str,
    module_name: str,
    timeout: float,
    replay: bool,
) -> ProofRecord:
    source = path.read_text()
    relative = path.relative_to(lean_dir)
    async with asyncio.timeout(timeout):
        imports = await source_header(
            source, repl=repl, project=lean_dir, timeout=min(timeout, 120.0)
        )
        async with LeanProcess(repl, lean_dir) as process:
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
                        logger.warning(
                            "Rejected %s:%s: %s", path, proof.range[0], error
                        )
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
    repl = build.repl_path()
    sem = asyncio.Semaphore(concurrency)
    ok_count = len(done_paths)
    fail_count = 0
    proofs_count = 0
    t0 = time.monotonic()

    mode = "a" if resume else "w"
    with records_path.open(mode) as rec_out, failures_path.open(mode) as fail_out:

        async def one(entry: dict[str, str]) -> None:
            nonlocal ok_count, fail_count, proofs_count
            rel_path = entry["path"]
            module_name = entry["module"]
            async with sem:
                try:
                    record = await extract_file_local(
                        lean_dir / rel_path,
                        lean_dir=lean_dir,
                        repl=repl,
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

        await asyncio.gather(*(one(e) for e in pending))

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
