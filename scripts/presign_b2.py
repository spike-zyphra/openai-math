#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# dependencies = ["boto3>=1.35", "pydantic>=2.0"]
# ///
"""Mint object-scoped, time-limited Backblaze B2 S3 SigV4 presigned URL manifests.

Runs ONLY on the operator's trusted machine where `B2_API_KEY` ("<keyId> <appKey>")
lives. Cloud workers (RunPod, Colab) receive only the JSON manifest of exact-key
presigned URLs — never `B2_API_KEY` or any bucket-wide credential.

Usage:
  uv run scripts/presign_b2.py \\
    --bucket <bucket> --prefix openai-math \\
    --shards-index /path/to/shards.txt --worker-index 1/6 \\
    --mode build --out /tmp/manifest-1of6.json
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
import urllib.request
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path

import boto3
from botocore.config import Config
from pydantic import BaseModel, ConfigDict, Field

sys.path.insert(0, str(Path(__file__).resolve().parent))
from list_shards import _shard_subject, assign_worker_shards

B2_AUTHORIZE_URL = "https://api.backblazeb2.com/b2api/v3/b2_authorize_account"
MAX_SIGV4_TTL_SEC = 7 * 24 * 3600 - 60  # S3 SigV4 hard max is 7 days
MAX_SUBJECT_PARTS = 4  # Up to 4 * ~4.5 GiB (~18 GiB) per subject archive
_PART_KEY_RE = re.compile(r"\.part([0-9]+)\.tar\.zst$")


class WorkerMode(StrEnum):
    BUILD = "build"
    EXTRACT = "extract"
    BOTH = "both"


class PresignedManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bucket: str
    prefix: str
    mode: WorkerMode
    worker_index: str
    expires_at: str
    lake_deps_get: str
    assigned_shards: list[str] = Field(default_factory=list)
    already_cached_subjects: list[str] = Field(default_factory=list)
    already_extracted_shards: list[str] = Field(default_factory=list)
    subjects_put: dict[str, str] = Field(default_factory=dict)
    subjects_get: dict[str, str] = Field(default_factory=dict)
    subjects_parts_put: dict[str, list[str]] = Field(default_factory=dict)
    subjects_parts_get: dict[str, list[str]] = Field(default_factory=dict)
    partial_subjects_get: dict[str, list[str]] = Field(default_factory=dict)
    shards_put: dict[str, str] = Field(default_factory=dict)
    shards_get: dict[str, str] = Field(default_factory=dict)


@dataclass(frozen=True)
class ExistingB2State:
    subjects: set[str] = field(default_factory=set)
    shards: set[str] = field(default_factory=set)
    partial_keys: dict[str, list[str]] = field(default_factory=dict)


def parse_b2_credentials(raw: str | None = None) -> tuple[str, str]:
    val = (raw if raw is not None else os.environ.get("B2_API_KEY", "")).strip()
    parts = val.split()
    if len(parts) != 2:
        raise SystemExit(
            "B2_API_KEY must be set to '<applicationKeyId> <applicationKey>'."
        )
    return parts[0], parts[1]


def discover_s3_endpoint(key_id: str, app_key: str) -> tuple[str, str]:
    """Resolve Backblaze B2 S3 endpoint URL and region via b2_authorize_account."""
    override = os.environ.get("B2_S3_ENDPOINT", "").strip()
    if override:
        match = re.search(r"s3\.([a-z0-9-]+)\.backblazeb2\.com", override)
        region = match.group(1) if match else "us-west-004"
        return override, region
    token = base64.b64encode(f"{key_id}:{app_key}".encode()).decode("ascii")
    req = urllib.request.Request(
        B2_AUTHORIZE_URL,
        headers={"Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    s3_url = data["apiInfo"]["storageApi"]["s3ApiUrl"]
    match = re.search(r"s3\.([a-z0-9-]+)\.backblazeb2\.com", s3_url)
    region = match.group(1) if match else "us-west-004"
    return s3_url, region


def make_s3_client(key_id: str, app_key: str, endpoint_url: str, region: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=region,
        aws_access_key_id=key_id,
        aws_secret_access_key=app_key,
        config=Config(signature_version="s3v4"),
    )


def default_s3_client():
    key_id, app_key = parse_b2_credentials()
    endpoint_url, region = discover_s3_endpoint(key_id, app_key)
    return make_s3_client(key_id, app_key, endpoint_url, region)


def list_prefix_keys(s3, bucket: str, prefix: str) -> set[str]:
    keys: set[str] = set()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents") or []:
            keys.add(obj["Key"])
    return keys


def subject_key(prefix: str, subject: str) -> str:
    return f"lean-cache/{prefix}/subjects/{subject}.tar.zst"


def subject_part_key(prefix: str, subject: str, part_idx: int) -> str:
    return f"lean-cache/{prefix}/subjects/{subject}.part{part_idx}.tar.zst"


def is_subject_marker_key(key: str) -> bool:
    """Return True for canonical `<Subject>.tar.zst` keys (excluding `.partN.tar.zst`)."""
    return key.endswith(".tar.zst") and not _PART_KEY_RE.search(key)


def partial_subject_prefix(prefix: str) -> str:
    return f"lean-cache/{prefix}/partial/"


def shard_key(prefix: str, shard_name: str) -> str:
    return f"lean-extract/{prefix}/shards/{shard_name}.tar.zst"


def lake_deps_key(prefix: str) -> str:
    return f"lean-cache/{prefix}/lake-deps.tar.zst"


def load_resolved_shards(shards_index: Path) -> list[Path]:
    raw_paths = [
        Path(line.strip())
        for line in shards_index.read_text().splitlines()
        if line.strip()
    ]
    return [p if p.exists() else shards_index.parent / p.name for p in raw_paths]


def _group_partial_keys(
    keys: set[str], prefix: str, valid_subjects: set[str]
) -> dict[str, list[str]]:
    base = partial_subject_prefix(prefix)
    grouped: dict[str, list[tuple[int, str]]] = {}
    for key in keys:
        if not key.startswith(base) or not key.endswith(".tar.zst"):
            continue
        name = key.removeprefix(base)
        part_match = _PART_KEY_RE.search(name)
        if part_match:
            subj = name[: part_match.start()]
            order = int(part_match.group(1))
        else:
            subj = name.removesuffix(".tar.zst")
            order = 0
        if subj in valid_subjects:
            grouped.setdefault(subj, []).append((order, key))
    return {subj: [k for _, k in sorted(items)] for subj, items in grouped.items()}


def fetch_existing_state(
    s3,
    *,
    bucket: str,
    prefix: str,
    all_shards: list[Path],
    mode: WorkerMode,
) -> ExistingB2State:
    all_subjects = {_shard_subject(p) for p in all_shards}
    subj_keys = list_prefix_keys(s3, bucket, f"lean-cache/{prefix}/subjects/")
    existing_subjects = {s for s in all_subjects if subject_key(prefix, s) in subj_keys}
    partial_raw = list_prefix_keys(s3, bucket, partial_subject_prefix(prefix))
    partial_keys = _group_partial_keys(partial_raw, prefix, all_subjects)
    existing_shards: set[str] = set()
    if mode in (WorkerMode.EXTRACT, WorkerMode.BOTH):
        ext_keys = list_prefix_keys(s3, bucket, f"lean-extract/{prefix}/shards/")
        existing_shards = {
            p.stem for p in all_shards if shard_key(prefix, p.stem) in ext_keys
        }
    return ExistingB2State(
        subjects=existing_subjects,
        shards=existing_shards,
        partial_keys=partial_keys,
    )


def build_manifest(
    *,
    bucket: str,
    prefix: str,
    shards_index: Path,
    worker_spec: str,
    mode: WorkerMode,
    ttl_seconds: int = 86400,
    check_existing: bool = True,
    exclude_existing: bool = True,
    s3=None,
    existing_state: ExistingB2State | None = None,
) -> PresignedManifest:
    if not (60 <= ttl_seconds <= MAX_SIGV4_TTL_SEC):
        raise ValueError(f"ttl_seconds must be in [60, {MAX_SIGV4_TTL_SEC}]")
    match = re.fullmatch(r"([0-9]+)/([0-9]+)", worker_spec)
    if not match:
        raise ValueError(f"--worker-index must be I/N, got: {worker_spec}")
    worker_idx, worker_total = int(match.group(1)), int(match.group(2))

    resolved = load_resolved_shards(shards_index)
    if s3 is None:
        s3 = default_s3_client()

    if existing_state is None:
        if check_existing:
            existing_state = fetch_existing_state(
                s3, bucket=bucket, prefix=prefix, all_shards=resolved, mode=mode
            )
        else:
            existing_state = ExistingB2State()

    existing_subjects = existing_state.subjects
    existing_shards = existing_state.shards

    # Exclude completed work before LPT bin-packing so remaining subjects/shards
    # balance evenly across all active workers.
    pack_pool = resolved
    if exclude_existing:
        if mode == WorkerMode.BUILD:
            pack_pool = [
                p for p in resolved if _shard_subject(p) not in existing_subjects
            ]
        elif mode in (WorkerMode.EXTRACT, WorkerMode.BOTH):
            pack_pool = [p for p in resolved if p.stem not in existing_shards]

    # Build/both modes upload one whole <Subject>.tar.zst per subject, so never
    # split a subject across multiple workers.
    whole_subjects = mode in (WorkerMode.BUILD, WorkerMode.BOTH)
    assigned = assign_worker_shards(
        pack_pool,
        worker_idx,
        worker_total,
        whole_subjects=whole_subjects,
    )
    subjects = list(dict.fromkeys(_shard_subject(p) for p in assigned))
    shard_names = [p.stem for p in assigned]

    def presign(op: str, key: str) -> str:
        return s3.generate_presigned_url(
            op,
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=ttl_seconds,
        )

    subjects_put: dict[str, str] = {}
    subjects_get: dict[str, str] = {}
    subjects_parts_put: dict[str, list[str]] = {}
    subjects_parts_get: dict[str, list[str]] = {}
    partial_subjects_get: dict[str, list[str]] = {}
    shards_put: dict[str, str] = {}
    shards_get: dict[str, str] = {}

    if mode in (WorkerMode.BUILD, WorkerMode.BOTH):
        for subj in subjects:
            subjects_put[subj] = presign("put_object", subject_key(prefix, subj))
            subjects_parts_put[subj] = [
                presign("put_object", subject_part_key(prefix, subj, k))
                for k in range(1, MAX_SUBJECT_PARTS + 1)
            ]

    # Read-only GET URLs for assigned subjects plus already-cached subjects (so
    # uncached builds can pre-pull already-cached cross-subject OAI imports).
    get_subjects = list(dict.fromkeys([*subjects, *sorted(existing_subjects)]))
    for subj in get_subjects:
        subjects_get[subj] = presign("get_object", subject_key(prefix, subj))
        subjects_parts_get[subj] = [
            presign("get_object", subject_part_key(prefix, subj, k))
            for k in range(1, MAX_SUBJECT_PARTS + 1)
        ]

    # Presign all available partial/ snapshots for uncached subjects (both
    # assigned subjects and cross-subject OAI.* imports they may depend on).
    for subj, pkeys in sorted(existing_state.partial_keys.items()):
        if subj not in existing_subjects and pkeys:
            partial_subjects_get[subj] = [presign("get_object", k) for k in pkeys]

    if mode in (WorkerMode.EXTRACT, WorkerMode.BOTH):
        for sname in shard_names:
            shards_put[sname] = presign("put_object", shard_key(prefix, sname))
            shards_get[sname] = presign("get_object", shard_key(prefix, sname))

    expires_at = (datetime.now(UTC) + timedelta(seconds=ttl_seconds)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    return PresignedManifest(
        bucket=bucket,
        prefix=prefix,
        mode=mode,
        worker_index=worker_spec,
        expires_at=expires_at,
        lake_deps_get=presign("get_object", lake_deps_key(prefix)),
        assigned_shards=shard_names,
        already_cached_subjects=sorted(existing_subjects),
        already_extracted_shards=sorted(existing_shards),
        subjects_put=subjects_put,
        subjects_get=subjects_get,
        subjects_parts_put=subjects_parts_put,
        subjects_parts_get=subjects_parts_get,
        partial_subjects_get=partial_subjects_get,
        shards_put=shards_put,
        shards_get=shards_get,
    )


def build_all_manifests(
    *,
    bucket: str,
    prefix: str,
    shards_index: Path,
    workers: int,
    mode: WorkerMode,
    ttl_seconds: int = 86400,
    check_existing: bool = True,
    exclude_existing: bool = True,
    s3=None,
) -> list[PresignedManifest]:
    """Mint a consistent disjoint partition of `workers` manifests from one B2 listing."""
    if workers < 1:
        raise ValueError(f"workers must be >= 1, got {workers}")
    if s3 is None:
        s3 = default_s3_client()
    resolved = load_resolved_shards(shards_index)
    if check_existing:
        existing_state = fetch_existing_state(
            s3, bucket=bucket, prefix=prefix, all_shards=resolved, mode=mode
        )
    else:
        existing_state = ExistingB2State()
    return [
        build_manifest(
            bucket=bucket,
            prefix=prefix,
            shards_index=shards_index,
            worker_spec=f"{i}/{workers}",
            mode=mode,
            ttl_seconds=ttl_seconds,
            check_existing=check_existing,
            exclude_existing=exclude_existing,
            s3=s3,
            existing_state=existing_state,
        )
        for i in range(1, workers + 1)
    ]


def write_manifest_file(manifest: PresignedManifest, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(manifest.model_dump_json(indent=2) + "\n")
    os.chmod(path, 0o600)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket",
        default=os.environ.get("B2_BUCKET"),
        required="B2_BUCKET" not in os.environ,
        help="Target B2 bucket name (or set B2_BUCKET).",
    )
    parser.add_argument(
        "--prefix",
        default="openai-math",
        help="Dataset prefix under lean-cache/ and lean-extract/ (default: openai-math).",
    )
    parser.add_argument(
        "--shards-index",
        type=Path,
        required=True,
        help="Path to shards.txt index generated by scripts/list_shards.py.",
    )
    parser.add_argument(
        "--worker-index",
        default="1/1",
        help="Worker LPT slice I/N (1-based, default: 1/1).",
    )
    parser.add_argument(
        "--all-workers",
        type=int,
        default=None,
        help="Mint manifests 1/N..N/N atomically into --out-dir (overrides --worker-index).",
    )
    parser.add_argument(
        "--mode",
        type=WorkerMode,
        choices=list(WorkerMode),
        default=WorkerMode.BUILD,
        help="Presign URLs for build, extract, or both (default: build).",
    )
    parser.add_argument(
        "--ttl-hours",
        type=float,
        default=24.0,
        help="URL expiry in hours (max ~168h for S3 SigV4; default: 24).",
    )
    parser.add_argument(
        "--no-check-existing",
        action="store_true",
        help="Skip listing B2 to detect already-cached subjects/shards.",
    )
    parser.add_argument(
        "--include-existing",
        action="store_true",
        help="Keep already-cached subjects/shards in the LPT assignment.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Write single manifest JSON to PATH (stdout if omitted).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Directory for manifest-IofN.json files when --all-workers is set.",
    )
    args = parser.parse_args()

    ttl_seconds = int(args.ttl_hours * 3600)
    if args.all_workers is not None:
        if args.out_dir is None:
            raise SystemExit("--all-workers requires --out-dir")
        manifests = build_all_manifests(
            bucket=args.bucket,
            prefix=args.prefix,
            shards_index=args.shards_index,
            workers=args.all_workers,
            mode=args.mode,
            ttl_seconds=ttl_seconds,
            check_existing=not args.no_check_existing,
            exclude_existing=not args.include_existing,
        )
        for i, manifest in enumerate(manifests, start=1):
            out_path = args.out_dir / f"manifest-{i}of{args.all_workers}.json"
            write_manifest_file(manifest, out_path)
            print(
                f"Wrote {out_path}: {len(manifest.assigned_shards)} shards, "
                f"{len(manifest.subjects_put)} put / {len(manifest.subjects_get)} get subjects",
                file=sys.stderr,
            )
        return

    manifest = build_manifest(
        bucket=args.bucket,
        prefix=args.prefix,
        shards_index=args.shards_index,
        worker_spec=args.worker_index,
        mode=args.mode,
        ttl_seconds=ttl_seconds,
        check_existing=not args.no_check_existing,
        exclude_existing=not args.include_existing,
    )
    if args.out is not None:
        write_manifest_file(manifest, args.out)
        print(
            f"Wrote manifest ({manifest.mode}, worker {manifest.worker_index}, "
            f"{len(manifest.assigned_shards)} shards, "
            f"{len(manifest.subjects_put)} put / {len(manifest.subjects_get)} get subjects, "
            f"{len(manifest.already_cached_subjects)} cached, expires {manifest.expires_at}) "
            f"-> {args.out}",
            file=sys.stderr,
        )
    else:
        print(manifest.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
