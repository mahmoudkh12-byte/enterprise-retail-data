"""Compare local pre-upload files with a downloaded copy of uploaded files.
Example:
  python scripts/reconcile_upload.py --before local_data/phase1/raw_upload --after downloaded_raw
The two directories must contain the same relative file paths.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path


def file_metrics(path: Path) -> dict:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    rows = None
    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8", newline="") as handle:
            rows = max(0, sum(1 for _ in csv.reader(handle)) - 1)
    return {"bytes": path.stat().st_size, "rows_excluding_header": rows, "sha256": digest}


def build_manifest(root: Path) -> dict:
    return {
        path.relative_to(root).as_posix(): file_metrics(path)
        for path in sorted(root.rglob("*")) if path.is_file()
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True, help="Local source directory")
    parser.add_argument("--after", type=Path, required=True, help="Downloaded Azure directory")
    parser.add_argument("--report", type=Path, default=Path("reconciliation_report.json"))
    args = parser.parse_args()
    before, after = build_manifest(args.before), build_manifest(args.after)
    names = sorted(set(before) | set(after))
    comparisons = [
        {"path": name, "before": before.get(name), "after": after.get(name),
         "match": before.get(name) == after.get(name)}
        for name in names
    ]
    report = {
        "before_file_count": len(before), "after_file_count": len(after),
        "matched_file_count": sum(row["match"] for row in comparisons),
        "mismatch_or_missing_count": sum(not row["match"] for row in comparisons),
        "files": comparisons,
    }
    args.report.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key != "files"}, indent=2))
    if report["mismatch_or_missing_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
