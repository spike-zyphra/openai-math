#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# ///
"""Manage RunPod CPU pods (up, ls, ssh, down) via RunPod REST API v2."""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = "https://api.runpod.io/v2"


class RunPodAPIError(RuntimeError):
    def __init__(self, status_code: int, method: str, path: str, body: str) -> None:
        self.status_code = status_code
        super().__init__(f"RunPod API {method} {path} HTTP {status_code}: {body[:600]}")


def get_api_key() -> str:
    key = os.environ.get("RUNPOD_CPU_API_KEY") or os.environ.get("RUNPOD_API_KEY")
    if not key:
        sys.exit("Set RUNPOD_CPU_API_KEY (or RUNPOD_API_KEY) before running.")
    return key


def api(
    api_key: str,
    method: str,
    path: str,
    payload: dict | None = None,
) -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "Authorization": f"Bearer {api_key}",
        "User-Agent": "openai-math-runpod/1.0",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        headers=headers,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as err:
        text = err.read().decode("utf-8", errors="replace")
        raise RunPodAPIError(err.code, method, path, text) from err


def ssh_command(pod: dict) -> list[str] | None:
    ssh = pod.get("ssh") or {}
    direct = ssh.get("direct")
    if isinstance(direct, dict) and direct.get("host") and direct.get("port"):
        user = direct.get("username") or "root"
        return [
            "ssh",
            "-A",
            "-o",
            "IdentitiesOnly=no",
            f"{user}@{direct['host']}",
            "-p",
            str(direct["port"]),
        ]
    proxy = ssh.get("proxy")
    if isinstance(proxy, dict) and proxy.get("host") and proxy.get("username"):
        port = proxy.get("port") or 22
        return [
            "ssh",
            "-A",
            "-o",
            "IdentitiesOnly=no",
            f"{proxy['username']}@{proxy['host']}",
            "-p",
            str(port),
        ]
    return None


def cmd_ls(api_key: str, args: argparse.Namespace) -> None:
    pods = api(api_key, "GET", "/pods").get("pods") or []
    rows = [p for p in pods if args.all or p.get("status") != "EXITED"]
    if not rows:
        print("No matching pods.")
        return
    print(
        f"{'id':<16} {'status':<10} {'flavor':<8} {'vCPU':>4} {'RAM':>6} "
        f"{'$/hr':>7} {'ssh':<38} {'name'}"
    )
    for pod in rows:
        cpu = pod.get("cpu") or {}
        flavor = cpu.get("id") or "gpu"
        vcpu = cpu.get("vcpuCount") or 0
        mem = cpu.get("memory") or 0
        cost = pod.get("cost") or 0.0
        cmd = ssh_command(pod)
        ssh_str = " ".join(cmd[2:]) if cmd else "-"
        print(
            f"{pod['id']:<16} {pod.get('status', '?'):<10} {flavor:<8} "
            f"{vcpu:>4} {mem:>4}GB ${cost:>5.3f} {ssh_str:<38} {pod.get('name', '')}"
        )


def resolve_pubkey(pubkey_path: str | None) -> str | None:
    if pubkey_path:
        text = Path(pubkey_path).expanduser().read_text()
        for line in text.splitlines():
            if line.strip():
                return line.strip()
        return None
    try:
        out = subprocess.run(
            ["ssh-add", "-L"],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        if out.returncode == 0:
            for line in out.stdout.splitlines():
                if line.strip():
                    return line.strip()
    except OSError:
        pass
    for candidate in ("~/.ssh/id_ed25519.pub", "~/.ssh/id_rsa.pub"):
        p = Path(candidate).expanduser()
        if p.is_file():
            for line in p.read_text().splitlines():
                if line.strip():
                    return line.strip()
    return None


def tcp_open(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def cmd_up(api_key: str, args: argparse.Namespace) -> None:
    payload: dict = {
        "name": args.name,
        "image": args.image,
        "cloud": "SECURE",
        "cpu": {
            "id": args.flavor,
            "vcpuCount": args.vcpu,
        },
        "disk": args.disk_gb,
        "ports": ["22/tcp"],
    }
    pubkey = resolve_pubkey(args.pubkey)
    if pubkey:
        payload["env"] = {"PUBLIC_KEY": pubkey}
    if args.datacenter_id:
        payload["dataCenterId"] = args.datacenter_id
    if args.network_volume_id:
        payload["mounts"] = {
            "network": [{"volumeId": args.network_volume_id, "path": "/workspace"}]
        }

    pod = api(api_key, "POST", "/pods", payload)
    pod_id = pod["id"]
    cpu = pod.get("cpu") or {}
    print(
        f"Created pod {pod_id} ({pod.get('name')}, "
        f"{cpu.get('id', args.flavor)} {cpu.get('vcpuCount', args.vcpu)}vCPU/"
        f"{cpu.get('memory', '?')}GB, ${pod.get('cost', 0):.3f}/hr)",
        flush=True,
    )
    if args.no_wait:
        return

    deadline = time.monotonic() + args.wait_timeout
    while time.monotonic() < deadline:
        cur = api(api_key, "GET", f"/pods/{pod_id}")
        if cur.get("status") == "RUNNING":
            direct = (cur.get("ssh") or {}).get("direct")
            if isinstance(direct, dict) and direct.get("host") and direct.get("port"):
                host = str(direct["host"])
                port = int(direct["port"])
                if tcp_open(host, port):
                    user = direct.get("username") or "root"
                    print(
                        f"SSH ready: ssh -A -o IdentitiesOnly=no {user}@{host} -p {port}"
                    )
                    return
        time.sleep(3)
    sys.exit(f"Timed out waiting for direct SSH on pod {pod_id}.")


def cmd_ssh(api_key: str, args: argparse.Namespace) -> None:
    pod = api(api_key, "GET", f"/pods/{args.pod_id}")
    cmd = ssh_command(pod)
    if cmd is None:
        sys.exit(
            f"Pod {args.pod_id} has no SSH endpoint yet (status={pod.get('status')})."
        )
    full = [*cmd, *args.remote_cmd]
    if args.exec:
        os.execvp("ssh", full)
    print(" ".join(full))


def cmd_down(api_key: str, args: argparse.Namespace) -> None:
    for pod_id in args.pod_ids:
        api(api_key, "DELETE", f"/pods/{pod_id}")
        print(f"Terminated pod {pod_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ls = sub.add_parser("ls", help="List RunPod pods")
    p_ls.add_argument("--all", action="store_true", help="Include EXITED pods")

    p_up = sub.add_parser("up", help="Create a RunPod CPU pod")
    p_up.add_argument("--name", default="oai-math-extract", help="Pod name")
    p_up.add_argument(
        "--flavor",
        default="cpu3g",
        choices=("cpu3c", "cpu3g", "cpu3m", "cpu5c", "cpu5g", "cpu5m"),
        help="CPU flavor ID (default: cpu3g)",
    )
    p_up.add_argument(
        "--vcpu",
        type=int,
        default=16,
        help="Number of vCPUs (2, 4, 8, 16, or 32; default: 16)",
    )
    p_up.add_argument(
        "--disk-gb",
        type=int,
        default=120,
        help="Container disk size in GB (default: 120)",
    )
    p_up.add_argument(
        "--image",
        default="runpod/base:1.0.2-ubuntu2404",
        help="Container image (default: runpod/base:1.0.2-ubuntu2404)",
    )
    p_up.add_argument(
        "--pubkey",
        default=None,
        help="Path to SSH public key (default: ssh-add -L or ~/.ssh/id_*.pub)",
    )
    p_up.add_argument("--datacenter-id", default=None, help="Optional datacenter ID")
    p_up.add_argument(
        "--network-volume-id", default=None, help="Optional network volume ID"
    )
    p_up.add_argument(
        "--no-wait", action="store_true", help="Return immediately without waiting"
    )
    p_up.add_argument(
        "--wait-timeout",
        type=int,
        default=300,
        help="Seconds to wait for RUNNING + SSH",
    )

    p_ssh = sub.add_parser("ssh", help="Print or exec SSH command for a pod")
    p_ssh.add_argument("pod_id", help="Pod ID")
    p_ssh.add_argument(
        "--exec", action="store_true", help="Replace process with ssh invocation"
    )
    p_ssh.add_argument("remote_cmd", nargs=argparse.REMAINDER, help="Optional command")

    p_down = sub.add_parser("down", help="Terminate one or more pods")
    p_down.add_argument("pod_ids", nargs="+", help="Pod IDs to terminate")

    args = parser.parse_args()
    api_key = get_api_key()
    try:
        if args.cmd == "ls":
            cmd_ls(api_key, args)
        elif args.cmd == "up":
            cmd_up(api_key, args)
        elif args.cmd == "ssh":
            cmd_ssh(api_key, args)
        elif args.cmd == "down":
            cmd_down(api_key, args)
    except RunPodAPIError as err:
        sys.exit(str(err))


if __name__ == "__main__":
    main()
