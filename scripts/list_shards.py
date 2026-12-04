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
    args = parser.parse_args()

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
