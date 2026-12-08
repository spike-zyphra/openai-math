#!/usr/bin/env python3
"""Enumerate `lean/OAI` modules and partition them into extraction shards.

Supports scanning a local checkout (and optionally filtering to modules whose
direct imports are Mathlib/OAI-only, avoiding the 28 patched third-party deps).

Usage:
  python3 scripts/list_shards.py --out shards/ --shard-size 250
  python3 scripts/list_shards.py --subject ModelTheory --mathlib-only
"""

from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

IMPORT_RE = re.compile(r"^\s*import\s+([A-Za-z0-9_.'«»]+)")
ALLOWED_ROOTS = frozenset(
    {"Mathlib", "OAI", "Init", "Std", "Lean", "Batteries", "Qq", "Aesop"}
)


def direct_imports(path: Path) -> list[str]:
    imports: list[str] = []
    with path.open(errors="replace") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped or stripped.startswith("--"):
                continue
            match = IMPORT_RE.match(line)
            if match:
                imports.append(match.group(1))
                continue
            if stripped.startswith("/-"):
                continue
            break
    return imports


def is_mathlib_only(path: Path) -> bool:
    for mod in direct_imports(path):
        root = mod.split(".", 1)[0].strip("«»")
        if root not in ALLOWED_ROOTS:
            return False
    return True


def module_name(lean_dir: Path, path: Path) -> str:
    rel = path.relative_to(lean_dir).with_suffix("")
    return ".".join(rel.parts)


def _shard_subject(shard_path: Path) -> str:
    # shard-00012-AlgebraicGeometry.jsonl -> AlgebraicGeometry
    parts = shard_path.stem.split("-", 2)
    if len(parts) == 3 and parts[0] == "shard":
        return parts[2]
    raise ValueError(f"Unexpected shard filename: {shard_path.name}")


def _shard_entries(shard_path: Path) -> list[dict[str, str]]:
    return [
        json.loads(line) for line in shard_path.read_text().splitlines() if line.strip()
    ]


def _project_key(entry: dict[str, str]) -> str:
    parts = entry["module"].split(".")
    return ".".join(parts[:3]) if len(parts) >= 3 else entry["module"]


def assign_worker_shards(
    shard_paths: list[Path],
    worker_idx: int,
    worker_total: int,
    *,
    whole_subjects: bool = False,
) -> list[Path]:
    """Partition shards across `worker_total` workers via LPT bin-packing.

    Keeps whole subjects together when `whole_subjects=True` or when
    `worker_total` fits cleanly (<= 6 on openai/math, <1.6% cross-subject
    imports). For larger extract fleets (`whole_subjects=False`), splits
    oversized subjects along contiguous `OAI.<Subject>.<Project>` boundaries
    before packing. Preserves `shards.txt` order within each worker's slice so
    intra-subject Lake builds and `.c` IR pruning remain contiguous.
    """
    if worker_total < 1 or not (1 <= worker_idx <= worker_total):
        raise ValueError(f"Invalid worker spec {worker_idx}/{worker_total}")
    if worker_total == 1:
        return list(shard_paths)

    order = {p: idx for idx, p in enumerate(shard_paths)}
    shard_sizes: dict[Path, int] = {}
    shard_dom_project: dict[Path, str] = {}
    by_subject: dict[str, list[Path]] = defaultdict(list)

    for p in shard_paths:
        entries = _shard_entries(p)
        shard_sizes[p] = len(entries)
        proj_counts: dict[str, int] = defaultdict(int)
        for e in entries:
            proj_counts[_project_key(e)] += 1
        shard_dom_project[p] = (
            max(proj_counts, key=lambda k: (proj_counts[k], k))
            if proj_counts
            else _shard_subject(p)
        )
        by_subject[_shard_subject(p)].append(p)

    total_files = sum(shard_sizes.values())
    unit_cap = (total_files / worker_total) * 1.15

    # Build atomic packing units: whole subject if it fits within unit_cap,
    # otherwise contiguous runs of shards sharing the same dominant project.
    units: list[tuple[int, str, list[Path]]] = []
    for subj, paths in by_subject.items():
        subj_files = sum(shard_sizes[p] for p in paths)
        if whole_subjects or subj_files <= unit_cap or len(paths) == 1:
            units.append((subj_files, subj, paths))
            continue
        clusters: list[tuple[str, list[Path]]] = []
        for p in paths:
            dom = shard_dom_project[p]
            if clusters and clusters[-1][0] == dom:
                clusters[-1][1].append(p)
            else:
                clusters.append((dom, [p]))
        for ci, (dom, cpaths) in enumerate(clusters):
            cfiles = sum(shard_sizes[p] for p in cpaths)
            units.append((cfiles, f"{subj}#{ci}:{dom}", cpaths))

    # Deterministic LPT: largest units first, tie-break by name.
    units.sort(key=lambda u: (-u[0], u[1]))
    bin_loads = [0] * worker_total
    bin_shards: list[list[Path]] = [[] for _ in range(worker_total)]
    for ufiles, _, upaths in units:
        target = min(range(worker_total), key=lambda i: (bin_loads[i], i))
        bin_shards[target].extend(upaths)
        bin_loads[target] += ufiles

    selected = sorted(bin_shards[worker_idx - 1], key=lambda p: order[p])
    return selected


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean-dir", type=Path, default=repo_root / "lean")
    parser.add_argument(
        "--subject",
        action="append",
        default=None,
        help="Limit to specific OAI/<subject> directories (repeatable).",
    )
    parser.add_argument(
        "--mathlib-only",
        action="store_true",
        help="Keep only files whose direct imports are Mathlib/OAI/Lean core.",
    )
    parser.add_argument(
        "--shard-size",
        type=int,
        default=250,
        help="Maximum files per shard when writing `--out`.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Output directory for shard JSONL manifests (prints summary if omitted).",
    )
    parser.add_argument(
        "--shards-index",
        type=Path,
        default=None,
        help="Existing shards.txt index to partition with --select-worker.",
    )
    parser.add_argument(
        "--select-worker",
        default=None,
        help="Emit LPT-assigned shard paths for worker I/N (1-based) from --shards-index.",
    )
    parser.add_argument(
        "--whole-subjects",
        action="store_true",
        help="Never split a subject across workers (required when uploading per-subject caches).",
    )
    args = parser.parse_args()

    if args.select_worker is not None:
        if args.shards_index is None:
            raise SystemExit("--select-worker requires --shards-index")
        match = re.fullmatch(r"([0-9]+)/([0-9]+)", args.select_worker)
        if not match:
            raise SystemExit(f"--select-worker must be I/N, got: {args.select_worker}")
        worker_idx, worker_total = int(match.group(1)), int(match.group(2))
        all_paths = [
            Path(line.strip())
            for line in args.shards_index.read_text().splitlines()
            if line.strip()
        ]
        # Resolve relative to shards.txt directory if paths came from another host.
        resolved = [
            p if p.exists() else args.shards_index.parent / p.name for p in all_paths
        ]
        chosen_resolved = set(
            assign_worker_shards(
                resolved,
                worker_idx,
                worker_total,
                whole_subjects=args.whole_subjects,
            )
        )
        for orig, res in zip(all_paths, resolved):
            if res in chosen_resolved:
                print(orig)
        return

    oai_dir = args.lean_dir / "OAI"
    if not oai_dir.is_dir():
        raise SystemExit(f"Missing {oai_dir}; check out lean/OAI first.")

    subjects = set(args.subject) if args.subject else None
    by_subject: dict[str, list[dict[str, str]]] = defaultdict(list)

    for path in sorted(oai_dir.rglob("*.lean")):
        rel = path.relative_to(oai_dir)
        if len(rel.parts) < 2:
            continue
        subject = rel.parts[0]
        if subjects is not None and subject not in subjects:
            continue
        if args.mathlib_only and not is_mathlib_only(path):
            continue
        by_subject[subject].append(
            {
                "subject": subject,
                "path": str(path.relative_to(args.lean_dir)),
                "module": module_name(args.lean_dir, path),
            }
        )

    total = sum(len(rows) for rows in by_subject.values())
    print(f"Matched {total} Lean files across {len(by_subject)} subjects:")
    for subject, rows in sorted(
        by_subject.items(), key=lambda kv: (-len(kv[1]), kv[0])
    ):
        print(f"  {len(rows):6d}  OAI.{subject}")

    if args.out is None:
        return

    args.out.mkdir(parents=True, exist_ok=True)
    index: list[str] = []
    shard_idx = 0
    for subject in sorted(by_subject):
        rows = by_subject[subject]
        for start in range(0, len(rows), args.shard_size):
            chunk = rows[start : start + args.shard_size]
            shard_path = args.out / f"shard-{shard_idx:05d}-{subject}.jsonl"
            shard_path.write_text("\n".join(json.dumps(r) for r in chunk) + "\n")
            index.append(str(shard_path))
            shard_idx += 1
    (args.out / "shards.txt").write_text("\n".join(index) + "\n")
    print(
        f"Wrote {len(index)} shard files to {args.out} (index: {args.out / 'shards.txt'})"
    )


if __name__ == "__main__":
    main()
