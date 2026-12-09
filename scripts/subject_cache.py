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
import math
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
TARGET_PART_BYTES = int(3.2 * 1024**3)  # Target compressed size per split part
SUBJECT_PARTS_MARKER = ".oai-subject-parts.json"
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


def _pack_relpaths(lib_root: Path, relpaths: list[str], out_tar: Path) -> None:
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


def _partition_relpaths(
    lib_root: Path, relpaths: list[str], n_parts: int
) -> list[list[str]]:
    """Split `relpaths` into `n_parts` byte-balanced buckets (LPT)."""
    sized = sorted(
        ((p, (lib_root / p).stat().st_size) for p in relpaths),
        key=lambda item: item[1],
        reverse=True,
    )
    bins: list[list[str]] = [[] for _ in range(n_parts)]
    loads = [0] * n_parts
    for rel, sz in sized:
        idx = min(range(n_parts), key=loads.__getitem__)
        bins[idx].append(rel)
        loads[idx] += sz
    return [sorted(bucket) for bucket in bins if bucket]


def pack_subject_tarball(
    lean_dir: Path, subject: str, out_tar: Path
) -> tuple[int, int, list[str]]:
    """Pack all compiled artifacts for `subject`'s transitive closure into `out_tar`."""
    modules = subject_closure_modules(lean_dir, subject)
    relpaths = collect_built_relpaths(lean_dir, modules)
    if not relpaths:
        raise RuntimeError(
            f"No compiled .olean artifacts found for subject {subject} in {lean_dir}"
        )
    lib_root = lean_dir / ".lake" / "build" / "lib" / "lean"
    _pack_relpaths(lib_root, relpaths, out_tar)
    return len(modules), len(relpaths), relpaths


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


def _first_tar_member(src_tar: Path) -> str:
    """Return the first entry path inside a `.tar.zst` archive without extracting."""
    zstd_proc = subprocess.Popen(
        ["zstd", "-d", "-c", "-q", str(src_tar)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    assert zstd_proc.stdout is not None
    tar_proc = subprocess.Popen(
        ["tar", "-tf", "-"],
        stdin=zstd_proc.stdout,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    zstd_proc.stdout.close()
    assert tar_proc.stdout is not None
    first = tar_proc.stdout.readline().strip()
    tar_proc.stdout.close()
    tar_proc.terminate()
    zstd_proc.terminate()
    tar_proc.wait()
    zstd_proc.wait()
    return first


def curl_get_to_tar(
    get_url: str, dest_dir: Path, *, lean_dir_fallback: Path | None = None
) -> bool:
    """Download a `.tar.zst` via presigned GET and extract into `dest_dir`.

    When `lean_dir_fallback` is set and the archive's paths are anchored at
    `.lake/...` (as in partial snapshots), extracts into `lean_dir_fallback`
    instead of `dest_dir`. Returns False on HTTP 404 (cache miss).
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
        target = dest_dir
        if lean_dir_fallback is not None:
            first = _first_tar_member(tmp_path).removeprefix("./")
            if first.startswith(".lake/"):
                target = lean_dir_fallback
        _tar_zstd_unpack(tmp_path, target)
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
    part_urls = (manifest.get("subjects_parts_put") or {}).get(args.subject) or []
    lib_root = args.lean_dir / ".lake" / "build" / "lib" / "lean"
    tmp_parent = args.lean_dir / ".lake" / "tmp"
    tmp_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="subject-cache-", dir=tmp_parent) as tmpdir:
        tmp_path = Path(tmpdir)
        tar_path = tmp_path / f"{args.subject}.tar.zst"
        n_mods, n_files, relpaths = pack_subject_tarball(
            args.lean_dir, args.subject, tar_path
        )
        size = tar_path.stat().st_size
        size_mb = size / (1024 * 1024)
        if size <= MAX_SINGLE_PUT_BYTES:
            print(
                f"[subject_cache] Packed {args.subject}: {n_mods} closure modules, "
                f"{n_files} files ({size_mb:.1f} MiB) -> uploading...",
                flush=True,
            )
            curl_put(tar_path, put_url)
            print(f"[subject_cache] Uploaded {args.subject}.tar.zst", flush=True)
            return

        # Exceeds B2's 5 GiB single-PUT ceiling: split into byte-balanced parts
        # and upload `<Subject>.tar.zst` last as an atomic completion marker.
        tar_path.unlink(missing_ok=True)
        n_parts = max(2, math.ceil(size / TARGET_PART_BYTES))
        if n_parts > len(part_urls):
            raise RuntimeError(
                f"{args.subject} needs {n_parts} parts ({size_mb:.1f} MiB) but manifest "
                f"only presigned {len(part_urls)} part PUT URLs."
            )
        buckets = _partition_relpaths(lib_root, relpaths, n_parts)
        print(
            f"[subject_cache] {args.subject} ({size_mb:.1f} MiB > 5 GiB ceiling): "
            f"splitting into {len(buckets)} parts...",
            flush=True,
        )
        for idx, bucket in enumerate(buckets, start=1):
            part_tar = tmp_path / f"{args.subject}.part{idx}.tar.zst"
            _pack_relpaths(lib_root, bucket, part_tar)
            part_mb = part_tar.stat().st_size / (1024 * 1024)
            print(
                f"[subject_cache] Uploading {args.subject}.part{idx}.tar.zst "
                f"({len(bucket)} files, {part_mb:.1f} MiB)...",
                flush=True,
            )
            curl_put(part_tar, part_urls[idx - 1])
            part_tar.unlink(missing_ok=True)

        marker_dir = tmp_path / "marker"
        marker_dir.mkdir(parents=True, exist_ok=True)
        (marker_dir / SUBJECT_PARTS_MARKER).write_text(
            json.dumps({"subject": args.subject, "parts": len(buckets)}) + "\n"
        )
        marker_tar = tmp_path / f"{args.subject}.tar.zst"
        _tar_zstd_pack(
            ["-cf", "-", "-C", str(marker_dir), SUBJECT_PARTS_MARKER],
            marker_tar,
        )
        curl_put(marker_tar, put_url)
        print(
            f"[subject_cache] Uploaded {args.subject}.tar.zst marker ({len(buckets)} parts)",
            flush=True,
        )


def hydrate_c_stubs(lean_dir: Path, *, truncate_c: bool = False) -> int:
    """Materialize 0-byte `.c` + `.c.hash` stubs from `.trace` files for OAI modules.

    Lake validates that every output in `<Mod>.trace` (including `.c` + `.c.hash`)
    exists on disk before replaying a cached `.olean`. Since B2 caches omit `.c`
    IR (never compiled to native code during proof extraction), creating 0-byte
    `.c` stubs with matching `.c.hash` and timestamps lets Lake replay all cached
    `.olean`s with zero recompilation.
    """
    lib_root = lean_dir / ".lake" / "build" / "lib" / "lean"
    ir_root = lean_dir / ".lake" / "build" / "ir"
    oai_lib = lib_root / "OAI"
    if not oai_lib.is_dir():
        return 0
    hydrated = 0
    for trace_path in oai_lib.rglob("*.trace"):
        rel_no_ext = trace_path.relative_to(lib_root).with_suffix("")
        c_file = ir_root / f"{rel_no_ext}.c"
        ch_file = ir_root / f"{rel_no_ext}.c.hash"
        c_exists = c_file.is_file()
        ch_exists = ch_file.is_file()
        if c_exists and ch_exists and not (truncate_c and c_file.stat().st_size > 0):
            continue
        try:
            data = json.loads(trace_path.read_text(errors="replace"))
        except (OSError, json.JSONDecodeError):
            continue
        outputs = data.get("outputs")
        if not isinstance(outputs, dict):
            continue
        c_out = outputs.get("c")
        if not isinstance(c_out, str) or not c_out.endswith(".c"):
            continue
        c_hash = c_out.removesuffix(".c")
        try:
            st = trace_path.stat()
            c_file.parent.mkdir(parents=True, exist_ok=True)
            if not c_exists or truncate_c:
                c_file.write_bytes(b"")
                os.utime(c_file, (st.st_atime, st.st_mtime))
                ch_file.write_text(c_hash)
                os.utime(ch_file, (st.st_atime, st.st_mtime))
            elif not ch_exists:
                ch_file.write_text(c_hash)
                os.utime(ch_file, (st.st_atime, st.st_mtime))
            hydrated += 1
        except OSError:
            continue
    return hydrated


def _pull_subject_from_manifest(manifest: dict, lean_dir: Path, subject: str) -> int:
    """Pull a full (single or multi-part) cached subject. Returns 0/2/3."""
    get_url = (manifest.get("subjects_get") or {}).get(subject)
    if not get_url:
        return 2
    lib_root = lean_dir / ".lake" / "build" / "lib" / "lean"
    hit = curl_get_to_tar(get_url, lib_root)
    if not hit:
        return 3
    marker = lib_root / SUBJECT_PARTS_MARKER
    if marker.is_file():
        meta = json.loads(marker.read_text())
        marker.unlink(missing_ok=True)
        if meta.get("subject") == subject:
            n_parts = int(meta["parts"])
            part_urls = (manifest.get("subjects_parts_get") or {}).get(subject) or []
            if len(part_urls) < n_parts:
                raise RuntimeError(
                    f"{subject} requires {n_parts} parts but manifest has "
                    f"{len(part_urls)} subjects_parts_get URLs."
                )
            for idx in range(n_parts):
                part_hit = curl_get_to_tar(part_urls[idx], lib_root)
                if not part_hit:
                    raise RuntimeError(
                        f"Missing {subject}.part{idx + 1}.tar.zst (HTTP 404)"
                    )
                print(
                    f"[subject_cache] Restored {subject}.part{idx + 1}/{n_parts} -> {lib_root}",
                    flush=True,
                )
            hydrate_c_stubs(lean_dir)
            return 0
    hydrate_c_stubs(lean_dir)
    print(f"[subject_cache] Restored {subject}.tar.zst -> {lib_root}", flush=True)
    return 0


def cmd_pull_subject(args: argparse.Namespace) -> None:
    manifest = load_manifest(args.manifest)
    rc = _pull_subject_from_manifest(manifest, args.lean_dir, args.subject)
    if rc == 2:
        print(
            f"[subject_cache] No subjects_get URL for '{args.subject}'; cache miss.",
            file=sys.stderr,
        )
        sys.exit(2)
    if rc == 3:
        print(
            f"[subject_cache] Cache miss (404) for {args.subject}.tar.zst",
            file=sys.stderr,
        )
        sys.exit(3)


def cmd_pull_partial(args: argparse.Namespace) -> None:
    """Pre-warm cached/partial cross-subject deps and `partial/` snapshots for a subject."""
    manifest = load_manifest(args.manifest)
    lib_root = args.lean_dir / ".lake" / "build" / "lib" / "lean"
    marker_dir = args.lean_dir / ".lake" / "tmp" / "pulled-cache"
    marker_dir.mkdir(parents=True, exist_ok=True)
    restored = 0

    # 1. Pull already-cached or partial external OAI.<DepSubject> deps imported by `subject`
    #    whenever at least one needed transitive module from `dep` is still missing on disk.
    cached_subjects = set(manifest.get("already_cached_subjects") or [])
    subjects_get = manifest.get("subjects_get") or {}
    partial_map = manifest.get("partial_subjects_get") or {}
    if cached_subjects or partial_map:
        try:
            closure = subject_closure_modules(args.lean_dir, args.subject)
        except FileNotFoundError:
            closure = []
        ext_by_subj: dict[str, list[str]] = {}
        for mod in closure:
            parts = mod.split(".")
            if len(parts) >= 2 and parts[0] == "OAI" and parts[1] != args.subject:
                ext_by_subj.setdefault(parts[1], []).append(mod)
        for dep, dep_mods in sorted(ext_by_subj.items()):
            missing_dep = any(
                not (lib_root / Path(*m.split(".")).with_suffix(".olean")).is_file()
                for m in dep_mods
            )
            if not missing_dep:
                continue
            dep_marker = marker_dir / f"dep-{dep}.done"
            if dep_marker.is_file():
                continue
            if dep in cached_subjects and dep in subjects_get:
                rc = _pull_subject_from_manifest(manifest, args.lean_dir, dep)
                if rc == 0:
                    dep_marker.touch()
                    restored += 1
            elif dep in partial_map:
                dep_urls = partial_map[dep]
                dep_hit = False
                for idx, url in enumerate(dep_urls, start=1):
                    if curl_get_to_tar(url, lib_root, lean_dir_fallback=args.lean_dir):
                        restored += 1
                        dep_hit = True
                        print(
                            f"[subject_cache] Pre-warmed partial dep {dep} "
                            f"({idx}/{len(dep_urls)})",
                            flush=True,
                        )
                if dep_hit:
                    dep_marker.touch()

    # 2. Pull any `partial/` snapshots for `subject` itself (extracted last so own
    #    artifacts take precedence).
    own_marker = marker_dir / f"dep-{args.subject}.done"
    partial_urls = partial_map.get(args.subject) or []
    if partial_urls and not own_marker.is_file():
        own_hit = False
        for idx, url in enumerate(partial_urls, start=1):
            hit = curl_get_to_tar(url, lib_root, lean_dir_fallback=args.lean_dir)
            if hit:
                restored += 1
                own_hit = True
                print(
                    f"[subject_cache] Pre-warmed partial {args.subject} "
                    f"({idx}/{len(partial_urls)})",
                    flush=True,
                )
        if own_hit:
            own_marker.touch()

    if restored == 0:
        sys.exit(3)
    n_stubs = hydrate_c_stubs(args.lean_dir)
    if n_stubs:
        print(f"[subject_cache] Hydrated {n_stubs} .c trace stubs", flush=True)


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


def cmd_hydrate_c_stubs(args: argparse.Namespace) -> None:
    n = hydrate_c_stubs(args.lean_dir, truncate_c=args.truncate_c)
    print(
        f"[subject_cache] Hydrated {n} .c trace stubs (truncate_c={args.truncate_c})",
        flush=True,
    )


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

    p_pull_p = sub.add_parser(
        "pull-partial",
        help="Pre-warm cached cross-subject deps and any partial/ snapshots",
    )
    p_pull_p.add_argument("--lean-dir", type=Path, required=True)
    p_pull_p.add_argument("--subject", required=True)
    p_pull_p.add_argument("--manifest", type=Path, required=True)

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

    p_hc = sub.add_parser(
        "hydrate-c-stubs",
        help="Materialize 0-byte .c + .c.hash stubs from .trace files so Lake replays cached .oleans",
    )
    p_hc.add_argument("--lean-dir", type=Path, required=True)
    p_hc.add_argument(
        "--truncate-c",
        action="store_true",
        help="Also truncate non-empty .c IR files to 0 bytes while preserving .c.hash",
    )

    args = parser.parse_args()
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    handlers = {
        "push-subject": cmd_push_subject,
        "pull-subject": cmd_pull_subject,
        "pull-partial": cmd_pull_partial,
        "push-shard": cmd_push_shard,
        "pull-shard": cmd_pull_shard,
        "is-cached": cmd_is_cached,
        "is-extracted": cmd_is_extracted,
        "list-shards": cmd_list_shards,
        "mode": cmd_mode,
        "lake-deps-url": cmd_lake_deps_url,
        "worker-index": cmd_worker_index,
        "prune-oleans": cmd_prune_oleans,
        "hydrate-c-stubs": cmd_hydrate_c_stubs,
    }
    handlers[args.cmd](args)


if __name__ == "__main__":
    main()
