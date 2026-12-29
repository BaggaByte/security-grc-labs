"""Offline teaching lab. Policy checks are illustrative and do not imply certification."""
import argparse
from datetime import date
import json
from pathlib import Path
import sys

SAMPLE = Path(__file__).with_name("sample_evidence.json")


def check(data, as_of, log_dir):
    if not isinstance(data, dict):
        raise ValueError("expected a JSON object")
    findings = []
    for group, identity, flag in [("users", "name", "mfa"), ("assets", "asset_id", "encrypted")]:
        records = data.get(group)
        if not isinstance(records, list) or not records:
            raise ValueError(f"missing {group} evidence")
        seen = set()
        for row in records:
            if not isinstance(row, dict) or type(row.get(flag)) is not bool:
                raise ValueError(f"expected boolean {flag}")
            key = row.get(identity)
            if not isinstance(key, str) or not key.strip() or key.strip() in seen:
                raise ValueError(f"missing or duplicate {identity}")
            key = key.strip()
            seen.add(key)
            if not row[flag]:
                findings.append({"subject": key, "check": flag})
            if group == "users":
                days = (as_of - date.fromisoformat(str(row.get("last_login")))).days
                if days < 0:
                    raise ValueError("last_login cannot follow the assessment date")
                if days > 30:
                    findings.append({"subject": key, "check": "inactive", "days": days})
    if not log_dir.is_dir() or not any(
        not p.is_symlink() and p.is_file() and p.stat().st_size for p in log_dir.iterdir()
    ):
        findings.append({"subject": "logs", "check": "missing_log_evidence"})
    return {"as_of": as_of.isoformat(), "findings": findings, "count": len(findings)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--input", type=Path, default=SAMPLE)
    source.add_argument("--es-document", help="Read an existing assessment snapshot over verified HTTPS")
    parser.add_argument("--counts-only", action="store_true")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    try:
        if args.es_document is not None:
            from evidence_source import load_document
            data = load_document(args.es_document)
        else:
            data = json.loads(args.input.read_text(encoding="utf8"))
        result = check(data, args.as_of, args.logs)
        if args.counts_only or args.es_document is not None:
            del result["findings"]
    except (ValueError, OSError, RecursionError):
        parser.error("Unable to retrieve or validate complete evidence")
    print(json.dumps(result, indent=2))
    return int(args.strict and bool(result["count"]))


if __name__ == "__main__":
    sys.exit(main())
