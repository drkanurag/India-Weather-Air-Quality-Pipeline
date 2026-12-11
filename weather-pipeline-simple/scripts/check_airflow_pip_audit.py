"""Enforce narrowly scoped advisory policy on Airflow pip-audit JSON reports."""
from datetime import date
import json
from pathlib import Path
import sys


REQUIRED_EXCEPTION_FIELDS = (
    "advisory_id",
    "package",
    "installed_version",
    "reason",
    "exposure",
    "mitigation",
    "review_date",
)


def evaluate_airflow_audit(audit_data: dict, policy_data: dict, today: date | None = None) -> tuple[bool, list[str], dict]:
    if not isinstance(audit_data, dict) or not isinstance(audit_data.get("dependencies"), list):
        raise ValueError("Invalid pip-audit JSON report: missing 'dependencies' list")
    if len(audit_data["dependencies"]) == 0:
        raise ValueError("Invalid pip-audit JSON report: zero dependencies scanned")

    ref_today = today or date.today()
    allowed: set[tuple[str, str, str]] = set()
    expired: list[str] = []

    for exc in policy_data.get("exceptions", []):
        missing = [f for f in REQUIRED_EXCEPTION_FIELDS if not exc.get(f)]
        if missing:
            raise ValueError(f"Audit exception missing required fields {missing}: {exc}")
        review_dt = date.fromisoformat(str(exc["review_date"]))
        if review_dt < ref_today:
            expired.append(f"{exc['package']}=={exc['installed_version']} ({exc['advisory_id']}) expired {review_dt}")
        allowed.add((str(exc["package"]).lower(), str(exc["installed_version"]), str(exc["advisory_id"])))

    if expired:
        raise ValueError("Expired Airflow audit exceptions require re-evaluation: " + ", ".join(expired[:5]))

    unapproved: list[str] = []
    total_vulns = 0
    approved_vulns = 0
    for dep in audit_data["dependencies"]:
        pkg = str(dep.get("name", ""))
        ver = str(dep.get("version", ""))
        for vuln in dep.get("vulns", []):
            total_vulns += 1
            vid = str(vuln.get("id", ""))
            key = (pkg.lower(), ver, vid)
            if key in allowed:
                approved_vulns += 1
            else:
                fixes = vuln.get("fix_versions") or []
                unapproved.append(f"{pkg}=={ver} {vid} (fixes={fixes})")

    summary = {
        "dependencies_scanned": len(audit_data["dependencies"]),
        "total_advisories": total_vulns,
        "approved_scoped_exceptions": approved_vulns,
        "unapproved_advisories": len(unapproved),
    }
    return len(unapproved) == 0, unapproved, summary


def main() -> int:
    report_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("airflow-pip-audit.json")
    policy_path = (
        Path(sys.argv[2])
        if len(sys.argv) > 2
        else Path(__file__).resolve().parents[1] / "security" / "airflow_audit_exceptions.json"
    )
    if not report_path.exists():
        print(f"ERROR: pip-audit report not found at {report_path}", file=sys.stderr)
        return 2
    audit_data = json.loads(report_path.read_text(encoding="utf-8"))
    policy_data = json.loads(policy_path.read_text(encoding="utf-8"))
    passed, unapproved, summary = evaluate_airflow_audit(audit_data, policy_data)
    print(f"Airflow pip-audit policy summary: {json.dumps(summary)}")
    if not passed:
        print("Unapproved Airflow vulnerabilities detected:", file=sys.stderr)
        for item in unapproved[:25]:
            print(f"  - {item}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
