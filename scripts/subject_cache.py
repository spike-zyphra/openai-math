#!/usr/bin/env python3
"""Worker-side self-contained subject .olean and shard cache via presigned URLs.

Stdlib-only (relies on `curl`, `tar`, and `zstd` on PATH); requires zero cloud
credentials on the worker.

Each subject tarball packs the transitive `import OAI.*` closure of `OAI/<Subject>`
from `.lake/build/lib/lean/` so extraction nodes can pull one self-contained
`<Subject>.tar.zst` lazily and run `--skip-build`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import deque
from pathlib import Path

IMPORT_OAI_RE = re.compile(
    r"^\s*(?:(?:public|private|meta)\s+)*import\s+(?:all\s+)?(OAI\.[A-Za-z0-9_.'«»]+)"
)
IMPORT_ANY_RE = re.compile(r"^\s*(?:(?:public|private|meta)\s+)*import\b")
MAX_SINGLE_PUT_BYTES = 5 * 1024**3 - 1024**2  # B2 S3 single-PUT ceiling (~5 GiB)
OLEAN_SUFFIXES = (
    ".olean",
    ".olean.hash",
    ".olean.server",
    ".olean.server.hash",
    ".olean.private",
    ".olean.private.hash",
    ".ilean",
    ".ilean.hash",
    ".trace",
)


def direct_oai_imports(path: Path) -> list[str]:
    """Parse leading `import OAI.*` lines, skipping line and block comments."""
    imports: list[str] = []
    block_depth = 0
    with path.open(errors="replace") as handle:
        for line in handle:
            s = line.strip()
            if block_depth > 0:
                block_depth += s.count("/-") - s.count("-/")
                block_depth = max(0, block_depth)
                continue
            if not s or s.startswith("--"):
                continue
            if s.startswith("/-"):
                block_depth = max(0, s.count("/-") - s.count("-/"))
                continue
            if s == "module":
                continue
            match = IMPORT_OAI_RE.match(line)
            if match:
                imports.append(match.group(1).replace("«", "").replace("»", ""))
                continue
            if IMPORT_ANY_RE.match(line):
                continue
            break
    return imports


def module_to_lean_path(lean_dir: Path, module: str) -> Path:
    return lean_dir / Path(*module.split(".")).with_suffix(".lean")


def subject_closure_modules(lean_dir: Path, subject: str) -> list[str]:
    """Return every `OAI.*` module in `subject` plus all transitive `OAI.*` imports."""
    subj_dir = lean_dir / "OAI" / subject
    if not subj_dir.is_dir():
        raise FileNotFoundError(f"Subject directory not found: {subj_dir}")

    seen: set[str] = set()
    queue: deque[str] = deque()
    for lean_file in sorted(subj_dir.rglob("*.lean")):
        mod = ".".join(lean_file.relative_to(lean_dir).with_suffix("").parts)
        if mod not in seen:
            seen.add(mod)
            queue.append(mod)

    while queue:
        mod = queue.popleft()
        src = module_to_lean_path(lean_dir, mod)
        if not src.is_file():
            continue
        for dep in direct_oai_imports(src):
            if dep not in seen:
                seen.add(dep)
                queue.append(dep)
    return sorted(seen)


def collect_built_relpaths(lean_dir: Path, modules: list[str]) -> list[str]:
    lib_root = lean_dir / ".lake" / "build" / "lib" / "lean"
    relpaths: list[str] = []
    for mod in modules:
        base = lib_root / Path(*mod.split("."))
        for suffix in OLEAN_SUFFIXES:
            candidate = Path(f"{base}{suffix}")
            if candidate.is_file():
                relpaths.append(candidate.relative_to(lib_root).as_posix())
    return relpaths


def _tar_zstd_pack(tar_args: list[str], out_tar: Path) -> None:
    """Portable multi-threaded `tar | zstd -T0 -3` (works on GNU and BSD tar)."""
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    tar_proc = subprocess.Popen(["tar", *tar_args], stdout=subprocess.PIPE)
    assert tar_proc.stdout is not None
    zstd_proc = subprocess.Popen(
        ["zstd", "-T0", "-3", "-q", "-f", "-o", str(out_tar)],
        stdin=tar_proc.stdout,
    )
    tar_proc.stdout.close()
    zstd_rc = zstd_proc.wait()
    tar_rc = tar_proc.wait()
    if tar_rc != 0 or zstd_rc != 0:
        raise RuntimeError(f"tar|zstd pack failed (tar_rc={tar_rc}, zstd_rc={zstd_rc})")


def _tar_zstd_unpack(src_tar: Path, dest_dir: Path) -> None:
    """Portable `zstd -dc | tar -xf -` (works on GNU and BSD tar)."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    zstd_proc = subprocess.Popen(
        ["zstd", "-d", "-c", "-q", str(src_tar)], stdout=subprocess.PIPE
    )
    assert zstd_proc.stdout is not None
    tar_proc = subprocess.Popen(
        ["tar", "-xf", "-", "-C", str(dest_dir)],
        stdin=zstd_proc.stdout,
    )
    zstd_proc.stdout.close()
    tar_rc = tar_proc.wait()
    zstd_rc = zstd_proc.wait()
    if zstd_rc != 0 or tar_rc != 0:
        raise RuntimeError(
            f"zstd|tar unpack failed (zstd_rc={zstd_rc}, tar_rc={tar_rc})"
        )


def pack_subject_tarball(
    lean_dir: Path, subject: str, out_tar: Path
) -> tuple[int, int]:
    """Pack all compiled artifacts for `subject`'s transitive closure into `out_tar`."""
    modules = subject_closure_modules(lean_dir, subject)
    relpaths = collect_built_relpaths(lean_dir, modules)
    if not relpaths:
        raise RuntimeError(
            f"No compiled .olean artifacts found for subject {subject} in {lean_dir}"
        )
    lib_root = lean_dir / ".lake" / "build" / "lib" / "lean"
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", dir=out_tar.parent, delete=False
    ) as list_file:
        list_file.write("\n".join(relpaths) + "\n")
        list_path = Path(list_file.name)
    try:
        _tar_zstd_pack(
            ["-cf", "-", "-C", str(lib_root), "-T", str(list_path)],
            out_tar,
        )
    finally:
        list_path.unlink(missing_ok=True)
    return len(modules), len(relpaths)


def curl_put(src: Path, put_url: str) -> None:
    size = src.stat().st_size
    if size > MAX_SINGLE_PUT_BYTES:
        raise RuntimeError(
            f"{src.name} is {size / 1024**3:.2f} GiB, exceeding single-PUT ceiling "
            f"({MAX_SINGLE_PUT_BYTES / 1024**3:.2f} GiB)."
        )
    subprocess.run(
        [
            "curl",
            "-fS",
            "--retry",
            "4",
            "--retry-delay",
            "5",
            "-X",
            "PUT",
            "-T",
            str(src),
            put_url,
        ],
        check=True,
    )


def curl_get_to_tar(get_url: str, dest_dir: Path) -> bool:
    """Download a `.tar.zst` via presigned GET and extract into `dest_dir`.

    Returns False on HTTP 404 (cache miss), raises on other transport/tar errors.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        suffix=".tar.zst", dir=dest_dir, delete=False
    ) as tmp:
        tmp_path = Path(tmp.name)
    try:
        proc = subprocess.run(
            [
                "curl",
                "-sS",
                "-L",
                "--retry",
                "3",
                "--retry-delay",
                "5",
                "-w",
                "%{http_code}",
                "-o",
                str(tmp_path),
                get_url,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        code = proc.stdout.strip()
        if code == "404":
            return False
        if proc.returncode != 0 or not code.startswith("2"):
            raise RuntimeError(
                f"Presigned GET failed (rc={proc.returncode}, http={code}): "
                f"{proc.stderr.strip()[:300]}"
            )
        _tar_zstd_unpack(tmp_path, dest_dir)
        return True
    finally:
        tmp_path.unlink(missing_ok=True)


def load_manifest(path: Path) -> dict:
    return json.loads(path.read_text())


def cmd_push_subject(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    put_url = (manifest.get("subjects_put") or {}).get(args.subject)
    if not put_url:
        raise SystemExit(
            f"No subjects_put presigned URL for '{args.subject}' in {args.manifest}"
        )
    tmp_parent = args.lean_dir / ".lake" / "tmp"
    tmp_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="subject-cache-", dir=tmp_parent) as tmpdir:
        tar_path = Path(tmpdir) / f"{args.subject}.tar.zst"
        n_mods, n_files = pack_subject_tarball(args.lean_dir, args.subject, tar_path)
        size_mb = tar_path.stat().st_size / (1024 * 1024)
        print(
            f"[subject_cache] Packed {args.subject}: {n_mods} closure modules, "
            f"{n_files} files ({size_mb:.1f} MiB) -> uploading...",
            flush=True,
        )
        curl_put(tar_path, put_url)
        print(f"[subject_cache] Uploaded {args.subject}.tar.zst", flush=True)


def cmd_pull_subject(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    get_url = (manifest.get("subjects_get") or {}).get(args.subject)
    if not get_url:
        print(
            f"[subject_cache] No subjects_get URL for '{args.subject}'; cache miss.",
            file=sys.stderr,
        )
        sys.exit(2)
    lib_root = args.lean_dir / ".lake" / "build" / "lib" / "lean"
    hit = curl_get_to_tar(get_url, lib_root)
    if not hit:
        print(
            f"[subject_cache] Cache miss (404) for {args.subject}.tar.zst",
            file=sys.stderr,
        )
        sys.exit(3)
    print(
        f"[subject_cache] Restored {args.subject}.tar.zst -> {lib_root}",
        flush=True,
    )


def cmd_push_shard(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    put_url = (manifest.get("shards_put") or {}).get(args.shard_name)
    if not put_url:
        raise SystemExit(
            f"No shards_put presigned URL for '{args.shard_name}' in {args.manifest}"
        )
    if not args.shard_out.is_dir():
        raise SystemExit(f"Shard output dir does not exist: {args.shard_out}")
    with tempfile.TemporaryDirectory(
        prefix="shard-push-", dir=args.shard_out.parent
    ) as tmpdir:
        tar_path = Path(tmpdir) / f"{args.shard_name}.tar.zst"
        _tar_zstd_pack(
            ["-cf", "-", "-C", str(args.shard_out.parent), args.shard_out.name],
            tar_path,
        )
        curl_put(tar_path, put_url)
        size_kb = tar_path.stat().st_size / 1024
        print(
            f"[subject_cache] Uploaded shard {args.shard_name} ({size_kb:.1f} KiB)",
            flush=True,
        )


def cmd_pull_shard(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    get_url = (manifest.get("shards_get") or {}).get(args.shard_name)
    if not get_url:
        sys.exit(2)
    hit = curl_get_to_tar(get_url, args.out_dir)
    if not hit:
        sys.exit(3)
    print(
        f"[subject_cache] Restored shard {args.shard_name} -> {args.out_dir}",
        flush=True,
    )


def cmd_is_cached(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    cached = set(manifest.get("already_cached_subjects") or [])
    sys.exit(0 if args.subject in cached else 1)


def cmd_is_extracted(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    extracted = set(manifest.get("already_extracted_shards") or [])
    sys.exit(0 if args.shard_name in extracted else 1)


def cmd_list_shards(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    for shard_name in manifest.get("assigned_shards") or []:
        path = args.shards_dir / f"{shard_name}.jsonl"
        if not path.is_file():
            raise SystemExit(
                f"Manifest shard missing in {args.shards_dir}: {path.name} "
                "(ensure --shard-size matches the shards.txt used to mint the manifest)"
            )
        print(path)


def cmd_mode(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    print(manifest["mode"])


def cmd_lake_deps_url(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    print(manifest["lake_deps_get"])


def cmd_worker_index(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    print(manifest["worker_index"])


def cmd_prune_oleans(args: argparse.Namespace) -> None:
    target = args.lean_dir / ".lake" / "build" / "lib" / "lean" / "OAI" / args.subject
    if target.is_dir():
        shutil.rmtree(target, ignore_errors=True)
        print(f"[subject_cache] Pruned .oleans for {args.subject}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_push_s = sub.add_parser("push-subject", help="Pack & PUT <Subject>.tar.zst")
    p_push_s.add_argument("--lean-dir", type=Path, required=True)
    p_push_s.add_argument("--subject", required=True)
    p_push_s.add_argument("--manifest", type=Path, required=True)

    p_pull_s = sub.add_parser("pull-subject", help="GET & extract <Subject>.tar.zst")
    p_pull_s.add_argument("--lean-dir", type=Path, required=True)
    p_pull_s.add_argument("--subject", required=True)
    p_pull_s.add_argument("--manifest", type=Path, required=True)

    p_push_sh = sub.add_parser("push-shard", help="Pack & PUT <shard>.tar.zst")
    p_push_sh.add_argument("--shard-out", type=Path, required=True)
    p_push_sh.add_argument("--shard-name", required=True)
    p_push_sh.add_argument("--manifest", type=Path, required=True)

    p_pull_sh = sub.add_parser("pull-shard", help="GET & extract <shard>.tar.zst")
    p_pull_sh.add_argument("--out-dir", type=Path, required=True)
    p_pull_sh.add_argument("--shard-name", required=True)
    p_pull_sh.add_argument("--manifest", type=Path, required=True)

    p_chk = sub.add_parser(
        "is-cached",
        help="Exit 0 if subject is in manifest.already_cached_subjects",
    )
    p_chk.add_argument("--subject", required=True)
    p_chk.add_argument("--manifest", type=Path, required=True)

    p_ext = sub.add_parser(
        "is-extracted",
        help="Exit 0 if shard is in manifest.already_extracted_shards",
    )
    p_ext.add_argument("--shard-name", required=True)
    p_ext.add_argument("--manifest", type=Path, required=True)

    p_ls = sub.add_parser(
        "list-shards",
        help="Print resolved shard paths from manifest.assigned_shards",
    )
    p_ls.add_argument("--manifest", type=Path, required=True)
    p_ls.add_argument("--shards-dir", type=Path, required=True)

    p_mode = sub.add_parser("mode", help="Print manifest mode (build|extract|both)")
    p_mode.add_argument("--manifest", type=Path, required=True)

    p_ld = sub.add_parser("lake-deps-url", help="Print manifest.lake_deps_get")
    p_ld.add_argument("--manifest", type=Path, required=True)

    p_wi = sub.add_parser("worker-index", help="Print manifest.worker_index")
    p_wi.add_argument("--manifest", type=Path, required=True)

    p_pr = sub.add_parser(
        "prune-oleans", help="Delete OAI/<Subject> .oleans after extract"
    )
    p_pr.add_argument("--lean-dir", type=Path, required=True)
    p_pr.add_argument("--subject", required=True)

    args = parser.parse_args()
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    handlers = {
        "push-subject": cmd_push_subject,
        "pull-subject": cmd_pull_subject,
        "push-shard": cmd_push_shard,
        "pull-shard": cmd_pull_shard,
        "is-cached": cmd_is_cached,
        "is-extracted": cmd_is_extracted,
        "list-shards": cmd_list_shards,
        "mode": cmd_mode,
        "lake-deps-url": cmd_lake_deps_url,
        "worker-index": cmd_worker_index,
        "prune-oleans": cmd_prune_oleans,
    }
    handlers[args.cmd](args)


if __name__ == "__main__":
    main()
