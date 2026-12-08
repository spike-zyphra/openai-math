#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# ///
"""Query RunPod's GraphQL API for live CPU pod specs, stock, and hourly prices."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

API_URL = "https://api.runpod.io/graphql"


def get_api_key() -> str:
    key = os.environ.get("RUNPOD_CPU_API_KEY") or os.environ.get("RUNPOD_API_KEY")
    if not key:
        sys.exit("Set RUNPOD_CPU_API_KEY (or RUNPOD_API_KEY) before running.")
    return key


def gql(api_key: str, query: str) -> dict:
    req = urllib.request.Request(
        API_URL,
        data=json.dumps({"query": query}).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "User-Agent": "openai-math-runpod/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", errors="replace")
        sys.exit(f"RunPod API HTTP {err.code}: {body[:500]}")
    if payload.get("errors"):
        sys.exit(f"RunPod GraphQL error: {payload['errors']}")
    return payload["data"]


def main() -> None:
    api_key = get_api_key()
    flavors = gql(
        api_key,
        """
        {
          cpuFlavors {
            id
            displayName
            minVcpu
            maxVcpu
            ramMultiplier
            diskLimitPerVcpu
          }
        }
        """,
    )["cpuFlavors"]

    print(
        f"{'id':<7} {'tier':<20} {'RAM/vCPU':>8} {'Disk/vCPU':>9} "
        f"{'$/vCPU-hr':>10} {'8vCPU/hr':>10} {'16vCPU/hr':>10} "
        f"{'32vCPU/hr':>10} {'stock':>6}"
    )
    for flavor in flavors:
        fid = flavor["id"]
        ram_m = flavor["ramMultiplier"]
        subq_lines = ["{"]
        for vcpu in (2, 8, 16, 32):
            iid = f"{fid}-{vcpu}-{vcpu * ram_m}"
            subq_lines.append(
                f'  v{vcpu}: cpuFlavors {{ id specifics(input: {{ instanceId: "{iid}" }}) '
                f"{{ securePrice stockStatus }} }}"
            )
        subq_lines.append("}")
        sub = gql(api_key, "\n".join(subq_lines))
        prices: dict[int, float | None] = {}
        stock = "-"
        for vcpu in (2, 8, 16, 32):
            entry = next(x for x in sub[f"v{vcpu}"] if x["id"] == fid)
            sp = entry.get("specifics") or {}
            prices[vcpu] = sp.get("securePrice")
            if vcpu == 16 and sp.get("stockStatus"):
                stock = sp["stockStatus"]
        per_vcpu = prices[2] / 2.0 if prices[2] is not None else 0.0
        p8 = f"${prices[8]:.3f}" if prices[8] is not None else "-"
        p16 = f"${prices[16]:.3f}" if prices[16] is not None else "-"
        p32 = f"${prices[32]:.3f}" if prices[32] is not None else "-"
        print(
            f"{fid:<7} {flavor['displayName']:<20} {ram_m:>6}GB "
            f"{flavor['diskLimitPerVcpu']:>7}GB ${per_vcpu:>8.4f} "
            f"{p8:>10} {p16:>10} {p32:>10} {stock:>6}"
        )


if __name__ == "__main__":
    main()
