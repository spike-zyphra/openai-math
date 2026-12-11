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
import heapq
import json
import logging
import os
import platform
import re
import signal
import subprocess
import sys
import tempfile
import time
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING

sys.path.insert(0, str(Path(__file__).resolve().parent))
from subject_cache import direct_oai_imports, hydrate_c_stubs, module_to_lean_path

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


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_LAKE_FAILED_BUILDING_RE = re.compile(r"✖\s+\[\d+/\d+\]\s+Building\s+([A-Za-z0-9_.]+)")
_LAKE_ERROR_FILE_RE = re.compile(r"^error:\s+(.+?\.lean):\d+:\d+:", re.MULTILINE)


def _lean_path_to_module(lean_dir: Path, raw_path: str) -> str | None:
    """Map a `.lean` path under `lean_dir` (outside `.lake/`) to its module name."""
    p = Path(raw_path)
    if not p.is_absolute():
        p = lean_dir / p
    try:
        rel = p.relative_to(lean_dir)
    except ValueError:
        try:
            rel = p.resolve().relative_to(lean_dir.resolve())
        except (OSError, ValueError):
            return None
    if not rel.parts or rel.parts[0].startswith(".") or rel.suffix != ".lean":
        return None
    return ".".join(rel.with_suffix("").parts)


def _list_pgrp_lean_modules(pgid: int, lean_dir: Path) -> dict[int, str]:
    """Return `{pid: module}` for `lean` workers in process group `pgid` (Linux `/proc`)."""
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return {}
    active: dict[int, str] = {}
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return {}
    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        try:
            stat = (entry / "stat").read_text()
            rparen = stat.rfind(")")
            if rparen < 0:
                continue
            fields = stat[rparen + 2 :].split()
            if len(fields) < 3 or int(fields[2]) != pgid:
                continue
            raw_cmd = (entry / "cmdline").read_bytes()
        except (OSError, ValueError):
            continue
        if not raw_cmd:
            continue
        argv = [
            arg.decode("utf-8", errors="replace")
            for arg in raw_cmd.split(b"\x00")
            if arg
        ]
        if not argv or Path(argv[0]).name != "lean":
            continue
        for arg in argv[1:]:
            if not arg.startswith("-") and arg.endswith(".lean"):
                mod = _lean_path_to_module(lean_dir, arg)
                if mod:
                    active[pid] = mod
                break
    return active


def _parse_failed_lake_modules(output: str, lean_dir: Path) -> set[str]:
    """Extract failing module names from combined Lake stdout/stderr."""
    clean = _ANSI_RE.sub("", output)
    failed: set[str] = set()
    for match in _LAKE_FAILED_BUILDING_RE.finditer(clean):
        failed.add(match.group(1).rstrip(":"))
    for match in _LAKE_ERROR_FILE_RE.finditer(clean):
        mod = _lean_path_to_module(lean_dir, match.group(1).strip())
        if mod:
            failed.add(mod)
    return failed


def _read_combined_output(stdout_f, stderr_f) -> str:
    parts: list[str] = []
    for fh in (stdout_f, stderr_f):
        fh.seek(0)
        text = fh.read().decode("utf-8", errors="replace").strip()
        if text:
            parts.append(text)
    return "\n".join(parts)


def _run_lake_build(
    lean_dir: Path,
    modules: list[str],
    env: dict[str, str],
    timeout: float | None,
    module_timeout: float | None = None,
    poll_interval: float = 2.0,
) -> tuple[int, str, dict[str, str], set[str]]:
    """Run `lake build` with per-`lean`-process timeout enforcement.

    Kills individual hung `lean` workers that exceed `module_timeout` without
    aborting healthy sibling workers, returning `(rc, tail_err, timed_out_mods,
    parsed_failed_mods)` so `build_modules` prunes offending roots in O(1)
    instead of binary-searching repeated batch timeouts.
    """
    with (
        tempfile.TemporaryFile(mode="w+b") as stdout_f,
        tempfile.TemporaryFile(mode="w+b") as stderr_f,
    ):
        proc = subprocess.Popen(
            ["lake", "build", *modules],
            cwd=lean_dir,
            env=env,
            stdout=stdout_f,
            stderr=stderr_f,
            start_new_session=True,
        )
        start = time.monotonic()
        seen_pids: dict[int, float] = {}
        killed_pids: set[int] = set()
        timed_out_mods: dict[str, str] = {}
        timed_out_batch = False

        while True:
            wait_sec = poll_interval
            if timeout is not None and timeout > 0:
                remaining_sec = timeout - (time.monotonic() - start)
                if remaining_sec <= 0:
                    timed_out_batch = True
                    break
                wait_sec = min(wait_sec, remaining_sec)
            try:
                proc.wait(timeout=max(wait_sec, 0.05))
                break
            except subprocess.TimeoutExpired:
                pass

            if module_timeout is not None and module_timeout > 0:
                now = time.monotonic()
                active = _list_pgrp_lean_modules(proc.pid, lean_dir)
                for stale_pid in list(seen_pids):
                    if stale_pid not in active:
                        seen_pids.pop(stale_pid, None)
                for pid, mod in active.items():
                    if pid in killed_pids:
                        continue
                    first_seen = seen_pids.setdefault(pid, now)
                    if now - first_seen >= module_timeout:
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        except PermissionError:
                            continue
                        killed_pids.add(pid)
                        seen_pids.pop(pid, None)
                        timed_out_mods.setdefault(
                            mod, f"Timed out after {int(module_timeout)}s"
                        )

        if timed_out_batch:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
            combined = _read_combined_output(stdout_f, stderr_f)
            return (
                -1,
                f"Timed out after {int(timeout or 0)}s",
                timed_out_mods,
                _parse_failed_lake_modules(combined, lean_dir),
            )

        combined = _read_combined_output(stdout_f, stderr_f)
        return (
            proc.returncode,
            combined[-1000:],
            timed_out_mods,
            _parse_failed_lake_modules(combined, lean_dir),
        )


def _available_memory_gb() -> int | None:
    """Return container cgroup v2 memory limit (or host MemTotal) in GiB."""
    try:
        raw = Path("/sys/fs/cgroup/memory.max").read_text().strip()
        if raw.isdigit():
            return max(int(raw) // (1024**3), 1)
    except OSError:
        pass
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                kb = int(line.split()[1])
                return max(kb // (1024**2), 1)
    except (OSError, ValueError, IndexError):
        pass
    return None


def _default_build_jobs() -> int:
    """Return container-safe Lake job count bounded by cpuset and available RAM."""
    env_jobs = os.environ.get("LAKE_BUILD_JOBS", "").strip()
    if env_jobs.isdigit() and int(env_jobs) > 0:
        return int(env_jobs)
    try:
        cpus = len(os.sched_getaffinity(0))
    except AttributeError:
        cpus = os.cpu_count() or 8
    cpu_cap = min(cpus, 24) if cpus > 16 else max(cpus, 1)
    mem_gb = _available_memory_gb()
    if mem_gb is not None:
        # Heavy Lean elaborations peak at ~8-11 GiB each; cap jobs to avoid RAM thrash.
        return max(min(cpu_cap, mem_gb // 8), 1)
    return cpu_cap


def _missing_closure_graph(
    lean_dir: Path, modules: list[str]
) -> tuple[list[str], dict[str, set[str]], dict[str, list[str]]]:
    """Return missing `.olean` closure in deterministic topological order (deps first).

    Also returns `(direct_deps, reverse_deps)` restricted to the missing set so
    failures at a root module can immediately prune all transitive dependents.
    """
    seen: set[str] = set()
    raw_deps: dict[str, set[str]] = {}
    queue: deque[str] = deque()
    for mod in modules:
        if mod not in seen:
            seen.add(mod)
            queue.append(mod)
    while queue:
        mod = queue.popleft()
        src = module_to_lean_path(lean_dir, mod)
        deps: set[str] = set()
        if src.is_file():
            for dep in direct_oai_imports(src):
                if dep != mod:
                    deps.add(dep)
                    if dep not in seen:
                        seen.add(dep)
                        queue.append(dep)
        raw_deps[mod] = deps

    missing_set = {m for m in seen if not module_olean_path(lean_dir, m).exists()}
    direct_deps: dict[str, set[str]] = {}
    reverse_deps: dict[str, list[str]] = {m: [] for m in missing_set}
    in_deg: dict[str, int] = {}
    for m in missing_set:
        m_deps = raw_deps.get(m, set()) & missing_set
        direct_deps[m] = m_deps
        in_deg[m] = len(m_deps)
        for dep in m_deps:
            reverse_deps[dep].append(m)
    for dependents in reverse_deps.values():
        dependents.sort()

    # Kahn's algorithm with min-heap for deterministic leaf-first order.
    ready = [m for m, deg in in_deg.items() if deg == 0]
    heapq.heapify(ready)
    topo: list[str] = []
    while ready:
        cur = heapq.heappop(ready)
        topo.append(cur)
        for nxt in reverse_deps[cur]:
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                heapq.heappush(ready, nxt)
    if len(topo) < len(missing_set):
        placed = set(topo)
        topo.extend(sorted(missing_set - placed))
    return topo, direct_deps, reverse_deps


def _load_failed_build_cache(path: Path | None, lean_dir: Path) -> dict[str, str]:
    if path is None or not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {
        str(mod): str(err)
        for mod, err in raw.items()
        if not module_olean_path(lean_dir, str(mod)).exists()
    }


def _save_failed_build_cache(path: Path | None, root_failures: dict[str, str]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(root_failures, indent=2, sort_keys=True) + "\n")
    tmp.replace(path)


def build_modules(
    lean_dir: Path,
    modules: list[str],
    batch_size: int,
    build_timeout: float = 600.0,
    build_jobs: int | None = None,
    failed_cache_path: Path | None = None,
) -> dict[str, str]:
    """Compile shard modules in topological batches with root-frontier isolation.

    Checks both the shard's own modules and their transitive `OAI.*` imports so
    a partial cache cannot leave missing cross-subject `.olean` dependencies.
    Ordering dependencies before dependents and pruning transitive dependents
    when a root module fails prevents binary-split fallback from repeatedly
    re-running `lake build` on an unbuildable or timed-out upstream module.
    """
    missing, direct_deps, reverse_deps = _missing_closure_graph(lean_dir, modules)
    if not missing:
        return {}
    # Ensure cached OAI .olean/.trace pairs have .c + .c.hash stubs on disk so
    # Lake replays them instead of recompiling upstream cached subjects.
    hydrate_c_stubs(lean_dir)
    env = dict(os.environ)
    env.setdefault("GLIBC_TUNABLES", "glibc.malloc.mmap_max=0:glibc.malloc.arena_max=1")
    # Cap Lake's Lean task scheduler to container-safe parallelism (unsetting
    # LEAN_NUM_THREADS on 192-core hosts lets Lake spawn 192 lean procs and thrash RAM).
    jobs = build_jobs if build_jobs and build_jobs > 0 else _default_build_jobs()
    env["LEAN_NUM_THREADS"] = str(jobs)

    root_failures = _load_failed_build_cache(failed_cache_path, lean_dir)
    failed: dict[str, str] = {}

    def _mark_failed(root: str, reason: str, *, persist: bool = True) -> None:
        if persist and root not in root_failures:
            root_failures[root] = reason
            _save_failed_build_cache(failed_cache_path, root_failures)
        if root not in failed:
            failed[root] = reason
        q: deque[str] = deque([root])
        while q:
            bad = q.popleft()
            for dependent in reverse_deps.get(bad, ()):
                if dependent not in failed:
                    failed[dependent] = f"upstream build failed ({bad}): {reason}"
                    q.append(dependent)

    # Seed any previously recorded root failures before invoking Lake.
    missing_set = set(missing)
    for mod, reason in list(root_failures.items()):
        if mod in missing_set:
            _mark_failed(mod, reason, persist=False)

    module_timeout = build_timeout if build_timeout > 0 else None
    has_proc = Path("/proc").is_dir()

    def _build_batch(batch: list[str], *, cap_timeout: bool = False) -> None:
        while True:
            remaining = [
                m
                for m in batch
                if m not in failed and not module_olean_path(lean_dir, m).exists()
            ]
            if not remaining:
                return
            if build_timeout > 0:
                if len(remaining) == 1 or cap_timeout:
                    batch_timeout: float | None = (
                        build_timeout + 30.0 if has_proc else build_timeout
                    )
                else:
                    batch_timeout = (
                        max(build_timeout * 6, 3600.0)
                        if has_proc
                        else max(build_timeout * 3, 1800.0)
                    )
            else:
                batch_timeout = None

            rc, err_msg, timed_out_mods, parsed_failed = _run_lake_build(
                lean_dir,
                remaining,
                env,
                batch_timeout,
                module_timeout=module_timeout,
            )
            if rc == 0:
                return

            for mod, reason in sorted(timed_out_mods.items()):
                if mod in failed or module_olean_path(lean_dir, mod).exists():
                    continue
                if len(remaining) > 1:
                    # Verify solo before permanently pruning dependents: cold page
                    # cache or 4-way I/O contention can stall a fast `import Mathlib`
                    # root past `module_timeout` in a full batch.
                    solo_timeout = (
                        build_timeout + 30.0
                        if (build_timeout > 0 and has_proc)
                        else (build_timeout if build_timeout > 0 else None)
                    )
                    s_rc, s_err, s_to, _ = _run_lake_build(
                        lean_dir,
                        [mod],
                        env,
                        solo_timeout,
                        module_timeout=module_timeout,
                    )
                    if s_rc == 0 or module_olean_path(lean_dir, mod).exists():
                        continue
                    reason = s_to.get(mod) or s_err or reason
                _mark_failed(mod, reason)

            still_missing = [
                m
                for m in remaining
                if m not in failed and not module_olean_path(lean_dir, m).exists()
            ]
            if not still_missing:
                return

            still_set = set(still_missing)
            roots = [
                m for m in still_missing if not (direct_deps.get(m, set()) & still_set)
            ]
            root_set = set(roots)
            for mod in sorted(parsed_failed):
                if mod in root_set and mod not in failed:
                    _mark_failed(mod, err_msg or "lake build failed")

            # Strict progress check: re-run directly when at least one remaining
            # module was either pruned above or built during solo verification.
            if any(m in failed for m in remaining) or (
                bool(timed_out_mods) and len(still_missing) < len(remaining)
            ):
                batch = [
                    m
                    for m in still_missing
                    if m not in failed and not module_olean_path(lean_dir, m).exists()
                ]
                cap_timeout = False
                continue

            if len(still_missing) == 1:
                if len(remaining) == 1:
                    _mark_failed(still_missing[0], err_msg)
                else:
                    _build_batch(still_missing, cap_timeout=True)
                return

            timed_out = rc == -1
            # Fallback when neither per-lean watchdog nor Lake output identified
            # a failing root: isolate roots in the DAG before splitting.
            if roots and len(roots) < len(still_missing):
                if len(roots) == 1:
                    _build_batch(roots, cap_timeout=True)
                else:
                    mid = len(roots) // 2
                    _build_batch(roots[:mid], cap_timeout=timed_out)
                    _build_batch(roots[mid:], cap_timeout=timed_out)
                survivors = [
                    m
                    for m in still_missing
                    if m not in failed and not module_olean_path(lean_dir, m).exists()
                ]
                if survivors:
                    _build_batch(survivors, cap_timeout=timed_out)
                return

            mid = len(still_missing) // 2
            _build_batch(still_missing[:mid], cap_timeout=timed_out)
            _build_batch(still_missing[mid:], cap_timeout=timed_out)
            return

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
        if num_workers > 1:
            # Warm Lake's package configuration lock once before parallel REPL
            # startups so concurrent workers do not race for an exclusive lock.
            warm = await asyncio.create_subprocess_exec(
                "lake",
                "env",
                "true",
                cwd=lean_dir,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await warm.wait()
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
        "--build-timeout",
        type=float,
        default=600.0,
        help="Per-module lake build timeout in seconds (0 disables; default: 600)",
    )
    parser.add_argument(
        "--build-jobs",
        type=int,
        default=None,
        help="Max concurrent Lake build jobs (default: min(cpuset, 24))",
    )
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
        "--failed-build-cache",
        type=Path,
        default=None,
        help="Optional JSON file persisting failed root build modules across shards",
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
            args.lean_dir,
            [e["module"] for e in entries],
            args.build_batch_size,
            build_timeout=args.build_timeout,
            build_jobs=args.build_jobs,
            failed_cache_path=args.failed_build_cache,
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
