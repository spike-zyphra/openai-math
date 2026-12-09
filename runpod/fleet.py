#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# dependencies = ["boto3>=1.35", "pydantic>=2.0"]
# ///
"""Orchestrate a multi-pod RunPod CPU fleet with locally minted B2 presigned URLs.

`B2_API_KEY` stays strictly on the operator's machine. Each pod receives only
its own object-scoped, time-limited `presigned-manifest.json` (zero cloud
credentials on pods).

Usage:
  # Preview LPT subject/shard split across 6 pods (dry-run, no pods created):
  uv run runpod/fleet.py plan --workers 6 --mode build \
    --bucket <bucket> --shards-index /path/to/shards.txt

  # Launch 6x cpu3g-32-128 build pods (uploads self-contained <Subject>.tar.zst):
  uv run runpod/fleet.py up --name oai-build --workers 6 --mode build \
    --bucket <bucket> --shards-index /path/to/shards.txt \
    --repo-url git@github.com:org/openai-math.git --repo-ref main

  # Inspect fleet health, B2 progress, and auto-terminate finished pods:
  uv run runpod/fleet.py status --state ~/.cache/openai-math/fleet-oai-build.json --stop-done

  # Tear down all pods in the fleet:
  uv run runpod/fleet.py down --state ~/.cache/openai-math/fleet-oai-build.json
"""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import BaseModel, ConfigDict

RUNPOD_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = RUNPOD_DIR.parent / "scripts"
sys.path.insert(0, str(RUNPOD_DIR))
sys.path.insert(0, str(SCRIPTS_DIR))

import pod as pod_api
from list_shards import (
    _shard_entries,
    _shard_subject,
    assign_worker_shards,
)
from presign_b2 import (
    PresignedManifest,
    WorkerMode,
    build_all_manifests,
    default_s3_client,
    is_subject_marker_key,
    list_prefix_keys,
    load_resolved_shards,
    write_manifest_file,
)


class FleetWorker(BaseModel):
    model_config = ConfigDict(extra="forbid")

    index: int
    total: int
    pod_id: str
    pod_name: str
    manifest_path: str
    assigned_shards: int
    subjects: list[str]
    tmux_session: str
    out_dir: str


class FleetState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fleet_name: str
    mode: WorkerMode
    bucket: str
    prefix: str
    flavor: str
    vcpu: int
    disk_gb: int
    created_at: str
    max_runtime_hours: float = 12.0
    deadline_at: str | None = None
    workers: list[FleetWorker]


def default_state_path(fleet_name: str) -> Path:
    return Path.home() / ".cache" / "openai-math" / f"fleet-{fleet_name}.json"


def save_state(state: FleetState, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(state.model_dump_json(indent=2) + "\n")
    os.chmod(path, 0o600)


def load_state(path: Path) -> FleetState:
    return FleetState.model_validate_json(path.expanduser().read_text())


def ssh_base_for_pod(pod: dict, identity: str | None) -> list[str]:
    cmd = pod_api.ssh_command(pod)
    if cmd is None:
        raise RuntimeError(
            f"Pod {pod.get('id')} has no SSH endpoint (status={pod.get('status')})"
        )
    # Insert batch-safe options after `ssh` so fleet automation never hangs on host keys.
    extra = [
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "ConnectTimeout=15",
        "-o",
        "LogLevel=ERROR",
    ]
    if identity:
        extra.extend(["-i", str(Path(identity).expanduser())])
    return [cmd[0], *extra, *cmd[1:]]


def shard_file_counts(shards_index: Path) -> dict[str, int]:
    return {p.stem: len(_shard_entries(p)) for p in load_resolved_shards(shards_index)}


def print_plan_table(
    *,
    mode: WorkerMode,
    workers: int,
    bucket: str,
    prefix: str,
    per_worker_shards: list[list[str]],
    counts: dict[str, int],
    already_cached_subjects: list[str],
    already_extracted_shards: list[str],
) -> None:
    total_shards = sum(len(s) for s in per_worker_shards)
    total_files = sum(counts.get(name, 0) for s in per_worker_shards for name in s)
    print(
        f"Plan: mode={mode} workers={workers} bucket={bucket}/{prefix} "
        f"remaining={total_shards} shards ({total_files:,} files) | "
        f"already_cached_subjects={len(already_cached_subjects)} "
        f"already_extracted_shards={len(already_extracted_shards)}"
    )
    print(f"{'worker':<8} {'shards':>6} {'files':>8}  subjects")
    loads: list[int] = []
    for i, shards in enumerate(per_worker_shards, start=1):
        files = sum(counts.get(name, 0) for name in shards)
        loads.append(files)
        subjects = list(
            dict.fromkeys(_shard_subject(Path(f"{name}.jsonl")) for name in shards)
        )
        subj_str = ", ".join(subjects) if subjects else "(none)"
        print(f"{f'{i}/{workers}':<8} {len(shards):>6} {files:>8,}  {subj_str}")
    non_empty = [x for x in loads if x > 0]
    if non_empty:
        lo, hi = min(non_empty), max(non_empty)
        spread = 100.0 * (hi - lo) / hi if hi else 0.0
        print(f"Balance: min={lo:,} max={hi:,} files/worker (spread {spread:.1f}%)")


def wait_for_ssh(
    api_key: str, pod_id: str, identity: str | None, timeout_sec: int
) -> dict:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        cur = pod_api.api(api_key, "GET", f"/pods/{pod_id}")
        if cur.get("status") == "RUNNING":
            direct = (cur.get("ssh") or {}).get("direct")
            if isinstance(direct, dict) and direct.get("host") and direct.get("port"):
                host = str(direct["host"])
                port = int(direct["port"])
                if pod_api.tcp_open(host, port):
                    probe = subprocess.run(
                        [*ssh_base_for_pod(cur, identity), "true"],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=20,
                    )
                    if probe.returncode == 0:
                        return cur
        time.sleep(4)
    raise RuntimeError(f"Timed out waiting for SSH auth on pod {pod_id}")


def upload_file(ssh_cmd: list[str], local_path: Path, remote_path: str) -> None:
    remote_dir = str(Path(remote_path).parent)
    remote = (
        f"mkdir -p {shlex.quote(remote_dir)} && "
        f"cat > {shlex.quote(remote_path)} && "
        f"chmod 600 {shlex.quote(remote_path)}"
    )
    with local_path.open("rb") as fh:
        subprocess.run([*ssh_cmd, remote], stdin=fh, check=True)


def bootstrap_and_launch_worker(
    *,
    api_key: str,
    worker: FleetWorker,
    args: argparse.Namespace,
    log_dir: Path,
) -> tuple[FleetWorker, str]:
    pod = wait_for_ssh(api_key, worker.pod_id, args.identity, args.wait_timeout)
    ssh_cmd = ssh_base_for_pod(pod, args.identity)

    remote_manifest = "/workspace/out/presigned-manifest.json"
    upload_file(ssh_cmd, Path(worker.manifest_path), remote_manifest)

    env_parts = [f"REPO_URL={shlex.quote(args.repo_url)}"]
    if args.repo_ref:
        env_parts.append(f"REPO_REF={shlex.quote(args.repo_ref)}")
    if args.maxtac_url:
        env_parts.append(f"MAXTAC_URL={shlex.quote(args.maxtac_url)}")

    boot_flags: list[str] = []
    if args.mode == WorkerMode.BUILD:
        boot_flags.append("--skip-maxtac")
    if not args.no_lake_deps:
        boot_flags.extend(["--manifest", remote_manifest])
    flag_str = f" {' '.join(shlex.quote(f) for f in boot_flags)}" if boot_flags else ""

    log_dir.mkdir(parents=True, exist_ok=True)
    boot_log = log_dir / f"bootstrap-{worker.index}of{worker.total}.log"
    print(
        f"[{worker.pod_name}] Bootstrapping {worker.pod_id} -> {boot_log}", flush=True
    )
    with (
        (RUNPOD_DIR / "bootstrap_pod.sh").open("rb") as script_fh,
        boot_log.open("wb") as log_fh,
    ):
        proc = subprocess.run(
            [*ssh_cmd, f"{' '.join(env_parts)} bash -s --{flag_str}"],
            stdin=script_fh,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            check=False,
        )
    if proc.returncode != 0:
        tail = boot_log.read_text(errors="replace").splitlines()[-15:]
        raise RuntimeError(
            f"Bootstrap failed on {worker.pod_name} ({worker.pod_id}), "
            f"see {boot_log}:\n" + "\n".join(tail)
        )

    suite_parts = [
        "/workspace/openai-math/runpod/run_suite.sh",
        "--presigned-manifest",
        remote_manifest,
        "--out",
        worker.out_dir,
        "--timeout",
        str(args.timeout),
        "--idle-kill-minutes",
        str(args.idle_kill_minutes),
        "--max-runtime-hours",
        str(args.max_runtime_hours),
    ]
    if args.mode == WorkerMode.BUILD:
        suite_parts.append("--build-only")
    else:
        suite_parts.extend(["--concurrency", str(args.concurrency)])
    if args.extra_args:
        suite_parts.extend(["--extra-args", args.extra_args])

    suite_log = f"{worker.out_dir.rstrip('/')}.log"
    inner = " ".join(shlex.quote(p) for p in suite_parts)
    launch_cmd = (
        f"mkdir -p {shlex.quote(worker.out_dir)} && "
        f"tmux new-session -d -s {shlex.quote(worker.tmux_session)} "
        f"{shlex.quote(f'{inner} 2>&1 | tee {suite_log}')}"
    )
    subprocess.run([*ssh_cmd, launch_cmd], check=True)
    print(
        f"[{worker.pod_name}] Started tmux '{worker.tmux_session}' "
        f"({worker.assigned_shards} shards, log: {suite_log})",
        flush=True,
    )
    return worker, suite_log


def cmd_plan(args: argparse.Namespace) -> None:
    counts = shard_file_counts(args.shards_index)
    if args.no_check_existing and not os.environ.get("B2_API_KEY"):
        resolved = load_resolved_shards(args.shards_index)
        whole_subjects = args.mode in (WorkerMode.BUILD, WorkerMode.BOTH)
        per_worker = [
            [
                p.stem
                for p in assign_worker_shards(
                    resolved, i, args.workers, whole_subjects=whole_subjects
                )
            ]
            for i in range(1, args.workers + 1)
        ]
        print_plan_table(
            mode=args.mode,
            workers=args.workers,
            bucket=args.bucket or "<bucket>",
            prefix=args.prefix,
            per_worker_shards=per_worker,
            counts=counts,
            already_cached_subjects=[],
            already_extracted_shards=[],
        )
        return

    if not args.bucket:
        raise SystemExit("--bucket (or B2_BUCKET) is required when checking B2.")
    manifests = build_all_manifests(
        bucket=args.bucket,
        prefix=args.prefix,
        shards_index=args.shards_index,
        workers=args.workers,
        mode=args.mode,
        check_existing=not args.no_check_existing,
        exclude_existing=not args.include_existing,
    )
    print_plan_table(
        mode=args.mode,
        workers=args.workers,
        bucket=args.bucket,
        prefix=args.prefix,
        per_worker_shards=[m.assigned_shards for m in manifests],
        counts=counts,
        already_cached_subjects=manifests[0].already_cached_subjects,
        already_extracted_shards=manifests[0].already_extracted_shards,
    )


def cmd_up(args: argparse.Namespace) -> None:
    if args.mode != WorkerMode.BUILD and not args.maxtac_url:
        raise SystemExit("--maxtac-url is required for extract/both modes.")
    api_key = pod_api.get_api_key()
    pubkey = pod_api.resolve_pubkey(args.pubkey)
    if not pubkey:
        raise SystemExit(
            "No SSH public key found (pass --pubkey or load a key in ssh-agent)."
        )

    flavor = args.flavor or ("cpu3c" if args.mode == WorkerMode.EXTRACT else "cpu3g")
    disk_gb = args.disk_gb or (80 if args.mode == WorkerMode.EXTRACT else 120)
    state_path = (
        args.state.expanduser()
        if args.state is not None
        else default_state_path(args.name)
    )
    manifest_dir = state_path.parent / f"{args.name}-manifests"
    log_dir = state_path.parent / f"{args.name}-logs"

    manifests: list[PresignedManifest] = build_all_manifests(
        bucket=args.bucket,
        prefix=args.prefix,
        shards_index=args.shards_index,
        workers=args.workers,
        mode=args.mode,
        ttl_seconds=int(args.ttl_hours * 3600),
        check_existing=not args.no_check_existing,
        exclude_existing=not args.include_existing,
    )
    counts = shard_file_counts(args.shards_index)
    print_plan_table(
        mode=args.mode,
        workers=args.workers,
        bucket=args.bucket,
        prefix=args.prefix,
        per_worker_shards=[m.assigned_shards for m in manifests],
        counts=counts,
        already_cached_subjects=manifests[0].already_cached_subjects,
        already_extracted_shards=manifests[0].already_extracted_shards,
    )

    active_pairs = [
        (i, m) for i, m in enumerate(manifests, start=1) if m.assigned_shards
    ]
    if not active_pairs:
        print("All work is already cached/extracted in B2; no pods needed.")
        return

    now = datetime.now(UTC)
    deadline_at = (
        (now + timedelta(hours=args.max_runtime_hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
        if args.max_runtime_hours > 0
        else None
    )
    state = FleetState(
        fleet_name=args.name,
        mode=args.mode,
        bucket=args.bucket,
        prefix=args.prefix,
        flavor=flavor,
        vcpu=args.vcpu,
        disk_gb=disk_gb,
        created_at=now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        max_runtime_hours=args.max_runtime_hours,
        deadline_at=deadline_at,
        workers=[],
    )

    # Create pods and persist state immediately after each creation so partial
    # failures remain tear-downable via `fleet.py down`.
    out_dir = f"/workspace/out/{args.mode.value}"
    for idx, manifest in active_pairs:
        mpath = manifest_dir / f"manifest-{idx}of{args.workers}.json"
        write_manifest_file(manifest, mpath)
        pod_name = f"{args.name}-{idx}of{args.workers}"
        payload: dict = {
            "name": pod_name,
            "image": args.image,
            "cloud": "SECURE",
            "cpu": {"id": flavor, "vcpuCount": args.vcpu},
            "disk": disk_gb,
            "ports": ["22/tcp"],
            "env": {"PUBLIC_KEY": pubkey},
        }
        if args.datacenter_id:
            payload["dataCenterId"] = args.datacenter_id
        created = pod_api.api(api_key, "POST", "/pods", payload)
        pod_id = created["id"]
        subjects = list(
            dict.fromkeys(
                _shard_subject(Path(f"{s}.jsonl")) for s in manifest.assigned_shards
            )
        )
        worker = FleetWorker(
            index=idx,
            total=args.workers,
            pod_id=pod_id,
            pod_name=pod_name,
            manifest_path=str(mpath),
            assigned_shards=len(manifest.assigned_shards),
            subjects=subjects,
            tmux_session="suite",
            out_dir=out_dir,
        )
        state.workers.append(worker)
        save_state(state, state_path)
        print(
            f"Created {pod_name} ({pod_id}, {flavor}-{args.vcpu}, "
            f"${created.get('cost', 0):.3f}/hr)",
            flush=True,
        )

    errors: list[str] = []
    with ThreadPoolExecutor(max_workers=len(state.workers)) as pool:
        futs = {
            pool.submit(
                bootstrap_and_launch_worker,
                api_key=api_key,
                worker=w,
                args=args,
                log_dir=log_dir,
            ): w
            for w in state.workers
        }
        for fut in as_completed(futs):
            w = futs[fut]
            try:
                fut.result()
            except (
                RuntimeError,
                OSError,
                subprocess.SubprocessError,
                pod_api.RunPodAPIError,
            ) as exc:
                errors.append(f"{w.pod_name} ({w.pod_id}): {exc}")

    print(f"\nFleet state saved to: {state_path}")
    print(f"Monitor: uv run runpod/fleet.py status --state {state_path} --stop-done")
    print(f"Tear down: uv run runpod/fleet.py down --state {state_path}")
    if errors:
        raise SystemExit("Some workers failed to start:\n" + "\n".join(errors))


def probe_worker(api_key: str, worker: FleetWorker, identity: str | None) -> dict:
    try:
        pod = pod_api.api(api_key, "GET", f"/pods/{worker.pod_id}")
    except pod_api.RunPodAPIError as err:
        return {
            "worker": worker,
            "status": f"ERR({err.status_code})",
            "cost": 0.0,
            "tmux": "-",
            "done": False,
            "stopped_marker": False,
            "progress": "-",
            "disk": "-",
            "tail": "",
        }
    status = str(pod.get("status", "?"))
    cost = float(pod.get("cost") or 0.0)
    if status != "RUNNING":
        return {
            "worker": worker,
            "status": status,
            "cost": cost,
            "tmux": "off",
            "done": False,
            "stopped_marker": False,
            "progress": "-",
            "disk": "-",
            "tail": "",
        }
    try:
        ssh_cmd = ssh_base_for_pod(pod, identity)
        out_q = shlex.quote(worker.out_dir)
        log_q = shlex.quote(f"{worker.out_dir.rstrip('/')}.log")
        tmux_q = shlex.quote(worker.tmux_session)
        probe_script = (
            f"tmux has-session -t {tmux_q} 2>/dev/null && echo TMUX=up || echo TMUX=off; "
            f"ls {out_q}/worker-*.done >/dev/null 2>&1 && echo DONE=1 || echo DONE=0; "
            f"ls {out_q}/.idle_killed >/dev/null 2>&1 && echo IDLE=1 || echo IDLE=0; "
            f"ls {out_q}/.max_runtime_reached >/dev/null 2>&1 && echo TIMEDOUT=1 || echo TIMEDOUT=0; "
            f"pushed=$(wc -l < {out_q}/pushed-subjects.txt 2>/dev/null || echo 0); "
            f"shards=$(find {out_q} -maxdepth 2 \\( -name build_summary.json -o -name summary.json \\) 2>/dev/null | wc -l); "
            f'echo "PROG=$shards/{worker.assigned_shards} pushed=$pushed"; '
            f'df -h /workspace | awk \'NR==2 {{print "DISK="$5"("$4" free)"}}\'; '
            f'echo "TAIL=$(tail -n 1 {log_q} 2>/dev/null | cut -c1-120)"'
        )
        res = subprocess.run(
            [*ssh_cmd, probe_script],
            capture_output=True,
            text=True,
            timeout=25,
            check=False,
        )
        kv: dict[str, str] = {}
        for line in res.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                kv[k.strip()] = v.strip()
        done = kv.get("DONE") == "1"
        idle = kv.get("IDLE") == "1"
        timedout = kv.get("TIMEDOUT") == "1"
        tmux_state = kv.get("TMUX", "?")
        if idle:
            tmux_state += "(idle)"
        if timedout:
            tmux_state += "(timeout)"
        return {
            "worker": worker,
            "status": status,
            "cost": cost,
            "tmux": tmux_state,
            "done": done,
            "stopped_marker": done or idle or timedout,
            "progress": kv.get("PROG", "?"),
            "disk": kv.get("DISK", "?"),
            "tail": kv.get("TAIL", ""),
        }
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        return {
            "worker": worker,
            "status": status,
            "cost": cost,
            "tmux": "ssh-err",
            "done": False,
            "stopped_marker": False,
            "progress": str(exc)[:40],
            "disk": "-",
            "tail": "",
        }


def cmd_status(args: argparse.Namespace) -> None:
    state = load_state(args.state)
    api_key = pod_api.get_api_key()

    rows: list[dict] = []
    with ThreadPoolExecutor(max_workers=max(1, len(state.workers))) as pool:
        futs = [
            pool.submit(probe_worker, api_key, w, args.identity) for w in state.workers
        ]
        for fut in as_completed(futs):
            rows.append(fut.result())
    rows.sort(key=lambda r: r["worker"].index)

    deadline_expired = False
    deadline_str = "none"
    if state.deadline_at:
        deadline_dt = datetime.strptime(
            state.deadline_at, "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=UTC)
        rem = deadline_dt - datetime.now(UTC)
        if rem.total_seconds() <= 0:
            deadline_expired = True
            deadline_str = f"{state.deadline_at} (EXPIRED)"
        else:
            hrs, rem_s = divmod(int(rem.total_seconds()), 3600)
            mins = rem_s // 60
            deadline_str = f"{state.deadline_at} ({hrs}h{mins:02d}m left)"

    print(
        f"Fleet: {state.fleet_name} (mode={state.mode}, {state.flavor}-{state.vcpu}, "
        f"bucket={state.bucket}/{state.prefix}, deadline={deadline_str})"
    )
    print(
        f"{'name':<18} {'pod_id':<16} {'status':<8} {'tmux':<14} {'done':<5} "
        f"{'progress':<22} {'disk':<16} {'$/hr':>6}"
    )
    total_cost = 0.0
    to_stop: list[tuple[FleetWorker, str]] = []
    for r in rows:
        w: FleetWorker = r["worker"]
        if r["status"] == "RUNNING":
            total_cost += r["cost"]
        print(
            f"{w.pod_name:<18} {w.pod_id:<16} {r['status']:<8} {r['tmux']:<14} "
            f"{'yes' if r['done'] else 'no':<5} {r['progress']:<22} "
            f"{r['disk']:<16} ${r['cost']:>5.2f}"
        )
        if r["tail"]:
            print(f"  tail: {r['tail']}")
        if r["status"] == "RUNNING":
            if deadline_expired:
                to_stop.append((w, "deadline expired"))
            elif r["stopped_marker"] and r["tmux"].startswith("off"):
                to_stop.append((w, "finished/stopped"))

    print(f"Active burn: ${total_cost:.2f}/hr")

    if os.environ.get("B2_API_KEY"):
        try:
            s3 = default_s3_client()
            subj_keys = list_prefix_keys(
                s3, state.bucket, f"lean-cache/{state.prefix}/subjects/"
            )
            ext_keys = list_prefix_keys(
                s3, state.bucket, f"lean-extract/{state.prefix}/shards/"
            )
            subj_count = sum(1 for k in subj_keys if is_subject_marker_key(k))
            ext_count = sum(1 for k in ext_keys if k.endswith(".tar.zst"))
            print(
                f"B2 live: {subj_count} cached subjects, {ext_count} extracted shards"
            )
        except (OSError, BotoCoreError, ClientError) as exc:
            print(f"B2 listing skipped: {exc}", file=sys.stderr)

    if args.stop_done and to_stop:
        for w, reason in to_stop:
            try:
                pod_api.api(api_key, "DELETE", f"/pods/{w.pod_id}")
                print(f"Auto-terminated pod {w.pod_name} ({w.pod_id}): {reason}")
            except pod_api.RunPodAPIError as err:
                print(f"Failed to terminate {w.pod_id}: {err}", file=sys.stderr)


def cmd_down(args: argparse.Namespace) -> None:
    state = load_state(args.state)
    api_key = pod_api.get_api_key()
    wanted = set(args.pod_ids) if args.pod_ids else None
    for w in state.workers:
        if wanted is not None and w.pod_id not in wanted:
            continue
        try:
            pod_api.api(api_key, "DELETE", f"/pods/{w.pod_id}")
            print(f"Terminated {w.pod_name} ({w.pod_id})")
        except pod_api.RunPodAPIError as err:
            if err.status_code == 404:
                print(f"Already terminated: {w.pod_name} ({w.pod_id})")
            else:
                print(f"Error terminating {w.pod_id}: {err}", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_plan = sub.add_parser("plan", help="Dry-run LPT split (no pods created)")
    p_plan.add_argument("--bucket", default=os.environ.get("B2_BUCKET"))
    p_plan.add_argument("--prefix", default="openai-math")
    p_plan.add_argument("--shards-index", type=Path, required=True)
    p_plan.add_argument("--workers", type=int, default=6)
    p_plan.add_argument(
        "--mode",
        type=WorkerMode,
        choices=list(WorkerMode),
        default=WorkerMode.BUILD,
    )
    p_plan.add_argument("--no-check-existing", action="store_true")
    p_plan.add_argument("--include-existing", action="store_true")

    p_up = sub.add_parser("up", help="Create, bootstrap, and launch a RunPod fleet")
    p_up.add_argument("--name", default="oai-build", help="Fleet name prefix")
    p_up.add_argument("--workers", type=int, default=6, help="Number of pods")
    p_up.add_argument(
        "--mode",
        type=WorkerMode,
        choices=list(WorkerMode),
        default=WorkerMode.BUILD,
    )
    p_up.add_argument(
        "--bucket",
        default=os.environ.get("B2_BUCKET"),
        required="B2_BUCKET" not in os.environ,
    )
    p_up.add_argument("--prefix", default="openai-math")
    p_up.add_argument("--shards-index", type=Path, required=True)
    p_up.add_argument("--repo-url", required=True)
    p_up.add_argument("--repo-ref", default=None)
    p_up.add_argument("--maxtac-url", default=None)
    p_up.add_argument(
        "--flavor",
        default=None,
        choices=("cpu3c", "cpu3g", "cpu3m", "cpu5c", "cpu5g", "cpu5m"),
        help="Default: cpu3g for build/both, cpu3c for extract",
    )
    p_up.add_argument("--vcpu", type=int, default=32)
    p_up.add_argument(
        "--disk-gb",
        type=int,
        default=None,
        help="Default: 120 GB for build/both, 80 GB for extract",
    )
    p_up.add_argument("--image", default="runpod/base:1.0.2-ubuntu2404")
    p_up.add_argument("--pubkey", default=None)
    p_up.add_argument("-i", "--identity", default=None)
    p_up.add_argument("--datacenter-id", default=None)
    p_up.add_argument("--concurrency", type=int, default=16)
    p_up.add_argument("--timeout", type=int, default=180)
    p_up.add_argument("--ttl-hours", type=float, default=48.0)
    p_up.add_argument("--idle-kill-minutes", type=int, default=20)
    p_up.add_argument(
        "--max-runtime-hours",
        type=float,
        default=12.0,
        help="Hard max fleet/worker runtime in hours (0 disables; default: 12.0)",
    )
    p_up.add_argument("--wait-timeout", type=int, default=300)
    p_up.add_argument("--no-lake-deps", action="store_true")
    p_up.add_argument("--no-check-existing", action="store_true")
    p_up.add_argument("--include-existing", action="store_true")
    p_up.add_argument("--extra-args", default=None)
    p_up.add_argument("--state", type=Path, default=None)

    p_st = sub.add_parser("status", help="Inspect fleet health and B2 progress")
    p_st.add_argument("--state", type=Path, required=True)
    p_st.add_argument("-i", "--identity", default=None)
    p_st.add_argument(
        "--stop-done",
        action="store_true",
        help="Terminate pods that finished/timed out/idled out, or all pods past deadline",
    )

    p_dn = sub.add_parser("down", help="Terminate all (or selected) pods in a fleet")
    p_dn.add_argument("--state", type=Path, required=True)
    p_dn.add_argument("--pod-ids", nargs="*", default=None)

    args = parser.parse_args()
    if args.cmd == "plan":
        cmd_plan(args)
    elif args.cmd == "up":
        cmd_up(args)
    elif args.cmd == "status":
        cmd_status(args)
    elif args.cmd == "down":
        cmd_down(args)


if __name__ == "__main__":
    main()
