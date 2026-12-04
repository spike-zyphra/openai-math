#!/usr/bin/env python3
"""Extract Lean-checked `maxtac` ProofRecords for one `openai/math` shard.

Runs inside a Python environment with `maxtac` installed (e.g. a zetaproof venv).
Builds only the modules in the shard (in small batches to respect Linux
`vm.max_map_count`), then extracts `ProofRecord`s directly against the local
bootstrapped `lean/` checkout using a local `LeanProcessPool` (`ForkServer` on
Linux x86_64) to share preloaded imports via copy-on-write and avoid `maxtac`'s
default full-repo `lake build` over all 189k `OAI` files.

Usage:
  python scripts/extract_shard.py \\
    --shard shards/shard-00000-ModelTheory.jsonl \\
    --out out/shard-00000 \\
    --concurrency 2 --timeout 300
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
from maxtac.repl_adapter.data import ModuleHeader
from maxtac.repl_adapter.interaction import (
    LeanInteractionException,
    LeanProcessException,
    LeanRequestTimeout,
    TimeoutReason,
)
from maxtac.repl_adapter.process_pool import LeanProcessPool

DEFAULT_REPO_URL = "https://github.com/openai/math.git"
logger = logging.getLogger(__name__)


def git_rev(repo_root: Path) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo_root), "rev-parse", "HEAD"], text=True
    ).strip()


def canonical_header(source: str) -> str:
    """Strip Lean comments and collapse whitespace so identical imports share one ForkServer."""
    out: list[str] = []
    i, n, depth = 0, len(source), 0
    while i < n:
        if depth > 0:
            if source[i : i + 2] == "/-":
                depth += 1
                i += 2
            elif source[i : i + 2] == "-/":
                depth -= 1
                i += 2
            else:
                i += 1
        elif source[i : i + 2] == "/-":
            depth = 1
            i += 2
        elif source[i : i + 2] == "--":
            newline = source.find("\n", i + 2)
            i = n if newline == -1 else newline
        else:
            out.append(source[i])
            i += 1
    lines = [" ".join(line.split()) for line in "".join(out).splitlines()]
    kept = [line for line in lines if line]
    return "\n".join(kept) + "\n" if kept else ""


def build_modules(
    lean_dir: Path, modules: list[str], batch_size: int
) -> dict[str, str]:
    """Compile shard modules in small `lake build` batches to avoid mmap limits.

    Returns `{module: stderr}` for any modules that fail to build so callers can
    record build failures and still extract the remaining modules.
    """
    env = dict(os.environ)
    env.setdefault("GLIBC_TUNABLES", "glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1")
    env.setdefault("LEAN_NUM_THREADS", "1")
    failed: dict[str, str] = {}
    for start in range(0, len(modules), batch_size):
        batch = modules[start : start + batch_size]
        proc = subprocess.run(
            ["lake", "build", *batch],
            cwd=lean_dir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            continue
        if len(batch) == 1:
            failed[batch[0]] = (proc.stderr or proc.stdout).strip()[-1000:]
            continue
        for mod in batch:
            single = subprocess.run(
                ["lake", "build", mod],
                cwd=lean_dir,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            if single.returncode != 0:
                failed[mod] = (single.stderr or single.stdout).strip()[-1000:]
    return failed


class LocalPoolCache:
    """Refcounted local `LeanProcessPool` cache keyed by canonical import header.

    Never evicts a pool while tasks hold leases on it; when `max_pools` pools
    are active for other headers, callers wait until an idle pool can be evicted.
    """

    def __init__(
        self,
        repl: Path,
        lean_dir: Path,
        max_processes: int,
        timeout: float,
        *,
        preload: bool,
        max_pools: int = 1,
        rss_hard_limit: int | None = None,
    ):
        self.repl = repl
        self.lean_dir = lean_dir
        self.max_processes = max_processes
        self.timeout = timeout
        self.preload = preload
        self.max_pools = max_pools
        self.rss_hard_limit = rss_hard_limit
        self._pools: dict[str, LeanProcessPool] = {}
        self._leases: dict[str, int] = {}
        self._cond = asyncio.Condition()

    async def acquire_pool(self, header: ModuleHeader) -> tuple[str, LeanProcessPool]:
        key = canonical_header(header.source)
        async with self._cond:
            while True:
                pool = self._pools.get(key)
                if pool is not None:
                    self._leases[key] = self._leases.get(key, 0) + 1
                    return key, pool
                if len(self._pools) < self.max_pools:
                    break
                idle_key = next(
                    (k for k in self._pools if self._leases.get(k, 0) == 0), None
                )
                if idle_key is not None:
                    evicted = self._pools.pop(idle_key)
                    self._leases.pop(idle_key, None)
                    await evicted.shutdown_async()
                    break
                await self._cond.wait()

            normalized = ModuleHeader(source=key)
            init_timeout = min(self.timeout, 120.0)

            async def init_fresh(process):
                resp = await process.send_command_async(key, timeout=init_timeout)
                errors = [
                    str(m.get("data", m))
                    for m in resp.get("messages", [])
                    if m.get("severity") == "error"
                ]
                if errors:
                    raise LeanProcessException("\n".join(errors))

            pool = LeanProcessPool(
                self.repl,
                self.lean_dir,
                self.max_processes,
                env_setup_async=None if self.preload else init_fresh,
                preload_imports=normalized if self.preload else None,
                preload_workers=1,
                initialization_timeout=init_timeout,
                rss_hard_limit=self.rss_hard_limit
                if platform.system() == "Linux"
                else None,
                lease_timeout=self.timeout + init_timeout + 60.0,
                spawn_concurrency_limit=self.max_processes,
            )
            try:
                await pool.start_async()
            except BaseException:
                await asyncio.shield(pool.shutdown_async())
                self._cond.notify_all()
                raise
            self._pools[key] = pool
            self._leases[key] = 1
            return key, pool

    async def release_pool(self, key: str) -> None:
        async with self._cond:
            if key in self._leases:
                self._leases[key] = max(0, self._leases[key] - 1)
            self._cond.notify_all()

    async def aclose(self) -> None:
        pools = list(self._pools.values())
        self._pools.clear()
        self._leases.clear()
        for pool in pools:
            await pool.shutdown_async()


async def extract_file_local(
    path: Path,
    *,
    lean_dir: Path,
    repl: Path,
    pool_cache: LocalPoolCache,
    identity: LeanProject,
    commit: str,
    module_name: str,
    timeout: float,
    replay: bool,
) -> ProofRecord:
    source = path.read_text()
    relative = path.relative_to(lean_dir)
    imports = await source_header(
        source, repl=repl, project=lean_dir, timeout=min(timeout, 120.0)
    )
    pool_key, pool = await pool_cache.acquire_pool(imports)
    try:
        async with asyncio.timeout(timeout):
            entry = await pool.acquire_async(timeout=min(timeout, 120.0))
            if entry is None:
                raise LeanRequestTimeout(TimeoutReason.ACQUISITION)
            async with entry:
                process = entry.process
                assert process is not None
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
                            logger.warning(
                                "Rejected %s:%s: %s", path, proof.range[0], error
                            )
                            continue
                    accepted.append(ReplayProof.model_validate(proof.model_dump()))
    finally:
        await asyncio.shield(pool_cache.release_pool(pool_key))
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
    preload: bool,
    rss_hard_limit: int | None,
    build_failures: dict[str, str] | None = None,
) -> None:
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
    pool_cache = LocalPoolCache(
        repl,
        lean_dir,
        concurrency,
        timeout,
        preload=preload,
        rss_hard_limit=rss_hard_limit,
    )
    sem = asyncio.Semaphore(concurrency)
    ok_count = len(done_paths)
    fail_count = 0
    t0 = time.monotonic()

    rec_mode = "a" if resume else "w"
    try:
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
                            pool_cache=pool_cache,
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

            await asyncio.gather(*(one(e) for e in pending))
    finally:
        await pool_cache.aclose()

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
        "--no-preload",
        action="store_true",
        help="Disable ForkServer preload (use fresh Lean processes)",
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
    if not args.skip_build and entries:
        build_failures = build_modules(
            args.lean_dir, [e["module"] for e in entries], args.build_batch_size
        )

    preload = (
        not args.no_preload
        and platform.system() == "Linux"
        and platform.machine() == "x86_64"
    )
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
            preload=preload,
            rss_hard_limit=rss_hard_limit,
            build_failures=build_failures,
        )
    )


if __name__ == "__main__":
    main()
