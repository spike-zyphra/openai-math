#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# ///
"""Manage Google Colab High-RAM CPU workers for openai-math extraction via google-colab-cli."""

from __future__ import annotations

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path

COLAB_DIR = Path(__file__).resolve().parent


def require_colab() -> None:
    if not shutil.which("colab"):
        sys.exit(
            "colab CLI not found. Install it with: uv tool install google-colab-cli"
        )


def resolve_identity(identity: str | None) -> str | None:
    if identity:
        return str(Path(identity).expanduser())
    for candidate in (
        "~/.ssh/id_ed25519",
        "~/.ssh/id_ecdsa",
        "~/.ssh/id_rsa",
    ):
        p = Path(candidate).expanduser()
        if p.is_file():
            return str(p)
    return None


def ssh_base(session: str, identity: str | None) -> list[str]:
    proxy_parts = ["colab", "ssh", "--proxy-mode", "-s", session]
    if identity:
        proxy_parts.extend(["-i", identity])
    proxy_cmd = " ".join(shlex.quote(p) for p in proxy_parts)
    cmd = [
        "ssh",
        "-A",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "IdentitiesOnly=no",
        "-o",
        f"ProxyCommand={proxy_cmd}",
    ]
    if identity:
        cmd.extend(["-i", identity])
    cmd.append("root@colab")
    return cmd


def run(cmd: list[str], *, stdin_path: Path | None = None) -> None:
    if stdin_path is not None:
        with stdin_path.open("rb") as fh:
            subprocess.run(cmd, stdin=fh, check=True)
    else:
        subprocess.run(cmd, check=True)


def cmd_up(args: argparse.Namespace) -> None:
    names = (
        [args.prefix]
        if args.workers == 1
        else [f"{args.prefix}-{i}" for i in range(1, args.workers + 1)]
    )
    for name in names:
        cmd = ["colab", "new", "-s", name]
        if args.high_mem:
            cmd.append("--high-mem")
        if args.gpu:
            cmd.extend(["--gpu", args.gpu])
        if args.tpu:
            cmd.extend(["--tpu", args.tpu])
        run(cmd)
        run(["colab", "status", "-s", name])
    run(["colab", "usage"])


def cmd_ls(_args: argparse.Namespace) -> None:
    run(["colab", "sessions"])
    run(["colab", "usage"])


def cmd_ssh(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    cmd = ssh_base(args.session, identity)
    if args.remote_cmd:
        extra = args.remote_cmd
        if extra and extra[0] == "--":
            extra = extra[1:]
        cmd.extend(extra)
    os.execvp("ssh", cmd)


def cmd_bootstrap(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    env_parts = [
        f"REPO_URL={shlex.quote(args.repo_url)}",
    ]
    if args.repo_ref:
        env_parts.append(f"REPO_REF={shlex.quote(args.repo_ref)}")
    if args.maxtac_url:
        env_parts.append(f"MAXTAC_URL={shlex.quote(args.maxtac_url)}")
    if args.lake_deps_url:
        env_parts.append(f"LAKE_DEPS_URL={shlex.quote(args.lake_deps_url)}")
    flags: list[str] = []
    if args.skip_maxtac:
        flags.append("--skip-maxtac")
    if args.skip_lean_bootstrap:
        flags.append("--skip-lean-bootstrap")
    if args.presigned_manifest:
        local_manifest = Path(args.presigned_manifest).expanduser()
        if not local_manifest.is_file():
            sys.exit(f"Presigned manifest not found: {local_manifest}")
        remote_manifest = "/content/out/presigned-manifest.json"
        upload_cmd = (
            "mkdir -p /content/out && "
            f"cat > {shlex.quote(remote_manifest)} && "
            f"chmod 600 {shlex.quote(remote_manifest)}"
        )
        run([*ssh_base(args.session, identity), upload_cmd], stdin_path=local_manifest)
        # Allow Colab's single-session SSH proxy to release before opening the next tunnel.
        time.sleep(3)
        flags.extend(["--manifest", remote_manifest])
    flag_str = f" {' '.join(shlex.quote(f) for f in flags)}" if flags else ""
    remote = f"{' '.join(env_parts)} bash -s --{flag_str}"
    cmd = [*ssh_base(args.session, identity), remote]
    run(cmd, stdin_path=COLAB_DIR / "bootstrap.sh")


def cmd_run_suite(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    suite_parts = [
        "/content/openai-math/colab/run_suite.sh",
        "--concurrency",
        str(args.concurrency),
        "--timeout",
        str(args.timeout),
        "--out",
        args.out,
    ]
    if args.probe:
        suite_parts.append("--probe")
    if args.build_only:
        suite_parts.append("--build-only")
    if args.worker_index:
        suite_parts.extend(["--worker-index", args.worker_index])
    if args.presigned_manifest:
        local_manifest = Path(args.presigned_manifest).expanduser()
        if not local_manifest.is_file():
            sys.exit(f"Presigned manifest not found: {local_manifest}")
        remote_manifest = f"{args.out.rstrip('/')}/presigned-manifest.json"
        upload_cmd = (
            f"mkdir -p {shlex.quote(args.out)} && "
            f"cat > {shlex.quote(remote_manifest)} && "
            f"chmod 600 {shlex.quote(remote_manifest)}"
        )
        run([*ssh_base(args.session, identity), upload_cmd], stdin_path=local_manifest)
        time.sleep(3)
        suite_parts.extend(["--presigned-manifest", remote_manifest])
    if args.sync_dir:
        suite_parts.extend(["--sync-dir", args.sync_dir])
    if args.sync_gcs:
        suite_parts.extend(["--sync-gcs", args.sync_gcs])
    if args.idle_kill_minutes is not None:
        suite_parts.extend(["--idle-kill-minutes", str(args.idle_kill_minutes)])
    if args.max_runtime_hours is not None:
        suite_parts.extend(["--max-runtime-hours", str(args.max_runtime_hours)])
    if args.extra_args:
        suite_parts.extend(["--extra-args", args.extra_args])

    log_path = f"{args.out.rstrip('/')}.log"
    inner = " ".join(shlex.quote(p) for p in suite_parts)
    tmux_cmd = (
        f"mkdir -p {shlex.quote(args.out)} && "
        f"tmux new-session -d -s {shlex.quote(args.tmux_session)} "
        f"{shlex.quote(f'{inner} 2>&1 | tee {log_path}')}"
    )
    run([*ssh_base(args.session, identity), tmux_cmd])
    if args.kernel_keepalive:
        # Keep the Colab Jupyter kernel BUSY while the tmux session lives so
        # Colab's ~90m idle-kernel reaper does not reclaim the VM when the local
        # machine sleeps. Exits automatically when tmux ends or trips watchdog.
        keepalive_code = (
            "import subprocess, time\n"
            f"while subprocess.run(['tmux', 'has-session', '-t', {args.tmux_session!r}]).returncode == 0:\n"
            "    print('.', end='', flush=True)\n"
            "    time.sleep(60)\n"
        )
        proc = subprocess.Popen(
            ["colab", "exec", "-s", args.session, "--timeout", "0"],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        assert proc.stdin is not None
        proc.stdin.write(keepalive_code.encode("utf-8"))
        proc.stdin.close()
    print(
        f"Started tmux session '{args.tmux_session}' on Colab '{args.session}' "
        f"(kernel_keepalive={args.kernel_keepalive}). Log: {log_path}"
    )


def active_sessions() -> set[str]:
    out = subprocess.run(
        ["colab", "sessions"],
        capture_output=True,
        text=True,
        check=False,
    )
    names: set[str] = set()
    for line in out.stdout.splitlines():
        line = line.strip()
        if line.startswith("[") and "]" in line:
            name = line[1 : line.index("]")]
            if name != "colab":
                names.add(name)
    return names


def cmd_sync(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    dest = Path(args.dest).expanduser()
    dest.mkdir(parents=True, exist_ok=True)
    live = active_sessions()
    for session in args.sessions:
        if session not in live:
            print(f"[sync] skipping inactive session '{session}'", flush=True)
            continue
        ssh_cmd = ssh_base(session, identity)[:-1]  # strip root@colab
        rsh = " ".join(shlex.quote(p) for p in ssh_cmd)
        src = f"root@colab:{args.remote_dir.rstrip('/')}/"
        cmd = ["rsync", "-auz", "-e", rsh, src, f"{dest}/"]
        print(f"[sync] {session}:{args.remote_dir} -> {dest}", flush=True)
        run(cmd)


def cmd_attach(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    cmd = ssh_base(args.session, identity)
    # Insert -t before root@colab so tmux gets a PTY.
    cmd.insert(-1, "-t")
    cmd.append(f"tmux attach -t {shlex.quote(args.tmux_session)}")
    os.execvp("ssh", cmd)


def cmd_cache_save(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    out = Path(args.out).expanduser()
    out.parent.mkdir(parents=True, exist_ok=True)
    remote = (
        "cd /content/openai-math/lean && "
        "paths=$(ls -d .lake/packages/*/.lake/build .lake/build 2>/dev/null || true); "
        'if [ -z "$paths" ]; then echo "No Lake build dirs found" >&2; exit 1; fi; '
        "tar --zstd -cf - $paths"
    )
    cmd = [*ssh_base(args.session, identity), remote]
    print(f"[cache-save] {args.session} -> {out}", flush=True)
    with out.open("wb") as fh:
        subprocess.run(cmd, stdout=fh, check=True)
    size_mb = out.stat().st_size / (1024 * 1024)
    print(f"[cache-save] Wrote {out} ({size_mb:.1f} MiB)")


def cmd_cache_restore(args: argparse.Namespace) -> None:
    identity = resolve_identity(args.identity)
    cache = Path(args.cache).expanduser()
    if not cache.is_file():
        sys.exit(f"Cache archive not found: {cache}")
    remote = "mkdir -p /content/openai-math/lean && tar --zstd -xf - -C /content/openai-math/lean"
    cmd = [*ssh_base(args.session, identity), remote]
    print(f"[cache-restore] {cache} -> {args.session}", flush=True)
    run(cmd, stdin_path=cache)
    print(f"[cache-restore] Restored onto {args.session}")


def cmd_down(args: argparse.Namespace) -> None:
    for session in args.sessions:
        run(["colab", "stop", "-s", session])


def main() -> None:
    require_colab()
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_up = sub.add_parser("up", help="Create one or more Colab sessions")
    p_up.add_argument("--prefix", default="oai", help="Session name or prefix")
    p_up.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Number of parallel sessions (creates <prefix>-1..N when > 1)",
    )
    p_up.add_argument(
        "--high-mem",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Request High-RAM shape (default: true)",
    )
    p_up.add_argument("--gpu", default=None, help="Optional GPU (T4, L4, A100, H100)")
    p_up.add_argument("--tpu", default=None, help="Optional TPU (V5E1, V6E1)")

    sub.add_parser("ls", help="List active Colab sessions and compute balance")

    p_ssh = sub.add_parser("ssh", help="Open ssh -A shell to a Colab session")
    p_ssh.add_argument("session", help="Colab session name")
    p_ssh.add_argument("-i", "--identity", default=None, help="SSH private key path")
    p_ssh.add_argument("remote_cmd", nargs=argparse.REMAINDER, help="Optional command")

    p_boot = sub.add_parser("bootstrap", help="Bootstrap a Colab session over ssh -A")
    p_boot.add_argument("session", help="Colab session name")
    p_boot.add_argument(
        "--repo-url", required=True, help="Git URL for openai-math checkout"
    )
    p_boot.add_argument("--repo-ref", default=None, help="Optional branch/tag/SHA")
    p_boot.add_argument(
        "--maxtac-url", default=None, help="Optional pip/git URL for maxtac"
    )
    p_boot.add_argument("-i", "--identity", default=None, help="SSH private key path")
    p_boot.add_argument(
        "--skip-maxtac",
        action="store_true",
        help="Skip installing maxtac and building the Lean REPL (for --build-only workers)",
    )
    p_boot.add_argument(
        "--skip-lean-bootstrap",
        action="store_true",
        help="Skip scripts/bootstrap_lean.sh",
    )
    p_boot.add_argument(
        "--lake-deps-url",
        default=None,
        help="Presigned GET URL for lake-deps.tar.zst (skips lake exe cache get)",
    )
    p_boot.add_argument(
        "--presigned-manifest",
        default=None,
        help="Local presigned manifest JSON (uploaded to VM to restore lake-deps.tar.zst)",
    )

    p_run = sub.add_parser(
        "run-suite", help="Launch full extraction suite (or probe) in tmux on a session"
    )
    p_run.add_argument("session", help="Colab session name")
    p_run.add_argument("--probe", action="store_true", help="Run probe_suite.py")
    p_run.add_argument(
        "--build-only",
        action="store_true",
        help="Only run `lake build` across shards (no proof extraction)",
    )
    p_run.add_argument("--concurrency", type=int, default=8, help="Lean workers")
    p_run.add_argument("--timeout", type=int, default=180, help="Per-file timeout (s)")
    p_run.add_argument("--worker-index", default=None, help="Shard slice I/N (1-based)")
    p_run.add_argument(
        "--presigned-manifest",
        default=None,
        help="Local presigned B2 manifest JSON (uploaded to VM and passed to run_suite.sh)",
    )
    p_run.add_argument(
        "--sync-dir",
        default=None,
        help="Optional mounted durable directory (e.g. /content/drive/MyDrive/openai-math-out/full)",
    )
    p_run.add_argument(
        "--sync-gcs",
        default=None,
        help="Optional GCS prefix for per-shard + periodic rsync (gs://bucket/prefix)",
    )
    p_run.add_argument(
        "--idle-kill-minutes",
        type=int,
        default=15,
        help="Stop runner after N idle minutes (<5%% CPU and no output changes; 0 disables)",
    )
    p_run.add_argument(
        "--max-runtime-hours",
        type=float,
        default=None,
        help="Optional hard wall-clock ceiling in hours (0 disables)",
    )
    p_run.add_argument(
        "--kernel-keepalive",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Keep Colab Jupyter kernel BUSY while tmux runs so Colab does not idle-reap it (default: true)",
    )
    p_run.add_argument("--out", default="/content/out/full", help="Output dir on VM")
    p_run.add_argument("--tmux-session", default="extract", help="tmux session name")
    p_run.add_argument("--extra-args", default=None, help="Extra extract_shard.py args")
    p_run.add_argument("-i", "--identity", default=None, help="SSH private key path")

    p_sync = sub.add_parser(
        "sync", help="Rsync outputs from Colab session(s) to local disk"
    )
    p_sync.add_argument("sessions", nargs="+", help="Colab session names")
    p_sync.add_argument("--dest", required=True, help="Local destination directory")
    p_sync.add_argument(
        "--remote-dir", default="/content/out/full", help="Remote output dir on VM"
    )
    p_sync.add_argument("-i", "--identity", default=None, help="SSH private key path")

    p_att = sub.add_parser(
        "attach", help="Attach to the tmux session on a Colab worker"
    )
    p_att.add_argument("session", help="Colab session name")
    p_att.add_argument("--tmux-session", default="extract", help="tmux session name")
    p_att.add_argument("-i", "--identity", default=None, help="SSH private key path")

    p_cs = sub.add_parser(
        "cache-save",
        help="Stream Lake .lake/build artifacts from a worker to local .tar.zst",
    )
    p_cs.add_argument("session", help="Colab session name")
    p_cs.add_argument("--out", required=True, help="Local .tar.zst destination path")
    p_cs.add_argument("-i", "--identity", default=None, help="SSH private key path")

    p_cr = sub.add_parser(
        "cache-restore", help="Stream a local .tar.zst Lake cache onto a Colab worker"
    )
    p_cr.add_argument("session", help="Colab session name")
    p_cr.add_argument("--cache", required=True, help="Local .tar.zst archive path")
    p_cr.add_argument("-i", "--identity", default=None, help="SSH private key path")

    p_down = sub.add_parser("down", help="Stop one or more Colab sessions")
    p_down.add_argument("sessions", nargs="+", help="Colab session names to stop")

    args = parser.parse_args()
    if args.cmd == "up":
        cmd_up(args)
    elif args.cmd == "ls":
        cmd_ls(args)
    elif args.cmd == "ssh":
        cmd_ssh(args)
    elif args.cmd == "bootstrap":
        cmd_bootstrap(args)
    elif args.cmd == "run-suite":
        cmd_run_suite(args)
    elif args.cmd == "sync":
        cmd_sync(args)
    elif args.cmd == "attach":
        cmd_attach(args)
    elif args.cmd == "cache-save":
        cmd_cache_save(args)
    elif args.cmd == "cache-restore":
        cmd_cache_restore(args)
    elif args.cmd == "down":
        cmd_down(args)


if __name__ == "__main__":
    main()
