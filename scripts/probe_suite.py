#!/usr/bin/env python3
"""Run a stratified build + extraction probe across every `lean/OAI/*` subject.

For each subject directory:
  - Takes all files if `<= full_threshold` (default 10), else `--per-subject`
    files (preferring 1 file with external deps if any, plus small/median files).
  - Runs `scripts/extract_shard.py` per subject so build errors, schema errors,
    OOMs, and timeouts are isolated and cataloged across the entire repository.

Usage:
  python scripts/probe_suite.py --out out/probe --concurrency 2 --timeout 180
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import list_shards as ls


def classify_error(err: str) -> str:
    if err.startswith("BuildError:"):
        return "BuildError"
    if "SIGKILL" in err or "OOM" in err:
        return "OOM_SIGKILL"
    if err.startswith("TimeoutError"):
        return "TimeoutError"
    if "ValidationError" in err:
        return "ValidationError"
    if "Elaboration" in err:
        return "ElaborationError"
    return err.split(":", 1)[0].strip() or "Other"


def pick_probe_files(
    lean_dir: Path, per_subject: int, full_threshold: int
) -> dict[str, list[dict[str, str]]]:
    oai_dir = lean_dir / "OAI"
    by_subj: dict[str, list[Path]] = defaultdict(list)
    for path in sorted(oai_dir.rglob("*.lean")):
        rel = path.relative_to(oai_dir)
        if len(rel.parts) < 2:
            continue
        by_subj[rel.parts[0]].append(path)

    selected: dict[str, list[dict[str, str]]] = {}
    for subj, paths in sorted(by_subj.items(), key=lambda kv: (len(kv[1]), kv[0])):
        if len(paths) <= full_threshold:
            chosen = paths
        else:
            ext = [p for p in paths if not ls.is_mathlib_only(p)]
            pure = [p for p in paths if ls.is_mathlib_only(p)]
            pure.sort(key=lambda p: p.stat().st_size)
            chosen: list[Path] = []
            if ext:
                ext.sort(key=lambda p: p.stat().st_size)
                chosen.append(ext[0])
            need = per_subject - len(chosen)
            if pure and need > 0:
                idxs = [
                    int(i * (len(pure) - 1) / max(1, need))
                    for i in range(min(need, len(pure)))
                ]
                seen: set[Path] = set(chosen)
                for idx in idxs:
                    p = pure[idx]
                    if p not in seen:
                        chosen.append(p)
                        seen.add(p)
                for p in pure:
                    if len(chosen) >= per_subject:
                        break
                    if p not in seen:
                        chosen.append(p)
                        seen.add(p)
        selected[subj] = [
            {
                "subject": subj,
                "path": str(p.relative_to(lean_dir)),
                "module": ls.module_name(lean_dir, p),
            }
            for p in chosen
        ]
    return selected


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean-dir", type=Path, default=repo_root / "lean")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--per-subject", type=int, default=3)
    parser.add_argument("--full-threshold", type=int, default=10)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--build-batch-size", type=int, default=4)
    parser.add_argument("--skip-subject", action="append", default=[])
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    shards_dir = args.out / "shards"
    shards_dir.mkdir(parents=True, exist_ok=True)
    skip = set(args.skip_subject)

    selected = pick_probe_files(args.lean_dir, args.per_subject, args.full_threshold)
    total_files = sum(len(v) for k, v in selected.items() if k not in skip)
    print(
        f"[probe] Selected {total_files} files across "
        f"{len(selected) - len(skip & set(selected))} subjects",
        flush=True,
    )

    all_errors: Counter[str] = Counter()
    per_subject_results: list[dict] = []

    for subj, entries in selected.items():
        if subj in skip:
            continue
        shard_path = shards_dir / f"{subj}.jsonl"
        shard_path.write_text("\n".join(json.dumps(e) for e in entries) + "\n")
        subj_out = args.out / subj
        print(
            f"\n[probe] === {subj} ({len(entries)} files) ===",
            flush=True,
        )
        proc = subprocess.run(
            [
                sys.executable,
                str(repo_root / "scripts" / "extract_shard.py"),
                "--lean-dir",
                str(args.lean_dir),
                "--shard",
                str(shard_path),
                "--out",
                str(subj_out),
                "--concurrency",
                str(args.concurrency),
                "--timeout",
                str(args.timeout),
                "--build-batch-size",
                str(args.build_batch_size),
                "--resume",
            ],
            check=False,
        )
        summary_path = subj_out / "summary.json"
        if proc.returncode == 0 and summary_path.exists():
            s = json.loads(summary_path.read_text())
            fail_kinds: Counter[str] = Counter()
            fail_path = subj_out / "failures.jsonl"
            if fail_path.exists():
                for line in fail_path.read_text().splitlines():
                    if line.strip():
                        k = classify_error(json.loads(line)["error"])
                        fail_kinds[k] += 1
                        all_errors[k] += 1
            row = {"subject": subj, **s, "failure_kinds": dict(fail_kinds)}
            per_subject_results.append(row)
            print(
                f"[probe] {subj:24s} | ok={s['extracted']:2d}/{s['total']:2d} | "
                f"proofs={s['proofs']:4d} | {s['seconds']:6.1f}s | fails={dict(fail_kinds)}",
                flush=True,
            )
        else:
            all_errors["Crash"] += len(entries)
            per_subject_results.append(
                {"subject": subj, "total": len(entries), "crash_rc": proc.returncode}
            )
            print(f"[probe] {subj:24s} | CRASHED rc={proc.returncode}", flush=True)

    report = {
        "subjects": len(per_subject_results),
        "total_files": sum(r.get("total", 0) for r in per_subject_results),
        "extracted": sum(r.get("extracted", 0) for r in per_subject_results),
        "failed": sum(r.get("failed", 0) for r in per_subject_results),
        "proofs": sum(r.get("proofs", 0) for r in per_subject_results),
        "failure_taxonomy": dict(all_errors.most_common()),
        "per_subject": per_subject_results,
    }
    (args.out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("\n=== SUITE PROBE SUMMARY ===", flush=True)
    print(
        json.dumps({k: v for k, v in report.items() if k != "per_subject"}, indent=2),
        flush=True,
    )
    print("SUITE_PROBE_DONE", flush=True)


if __name__ == "__main__":
    main()
