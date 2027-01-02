#!/usr/bin/env python3
"""Validate B17/B18 external validation & sign-off evidence bundles (read-only).

This is a repository-side governance aid only. It validates the structure and
completeness of a JSON bundle describing real external validation (independent
driver/real network/TLS/mTLS/SNI/Nginx/target hardware/production shadow/gray)
and independent sign-off. It never generates timestamps, measurements, hashes
or signatures, never writes repository files and cannot prove that external
execution actually happened.

Usage:
  python3 .github/scripts/p0_external_evidence_check.py --self-test
  python3 .github/scripts/p0_external_evidence_check.py --evidence PATH
  python3 .github/scripts/p0_external_evidence_check.py --dry-run
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import re
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_TEMPLATE = (
    "docs/performance/design_reviews/p4_external_evidence_template_2027-01-01.json"
)
REQUIRED_SCENARIOS = (
    "driver-10k",
    "driver-20k",
    "driver-50k",
    "tls-mtls-sni-nginx",
    "production-shadow",
    "gray-window",
)
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
PLACEHOLDERS = {
    "",
    "tbd",
    "todo",
    "placeholder",
    "pending",
    "not executed",
    "not_executed",
    "未执行",
    "待填",
    "待外部执行",
    "assistant",
}


def bad_placeholder(value: Any) -> bool:
    if not isinstance(value, str):
        return True
    text = value.strip().lower()
    if text in PLACEHOLDERS:
        return True
    if "assistant" in text or "auto-generated" in text:
        return True
    return False


def parse_iso(value: Any) -> Optional[_dt.datetime]:
    if not isinstance(value, str) or bad_placeholder(value):
        return None
    try:
        dt = _dt.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_dt.timezone.utc)
    return dt


def validate_bundle(bundle: Any) -> List[str]:
    errors: List[str] = []
    if not isinstance(bundle, dict):
        return ["evidence bundle must be a JSON object"]
    if bundle.get("schema_version") != 1:
        errors.append("schema_version must be 1")
    if bundle.get("status") != "EXECUTED":
        errors.append(
            "status must be EXECUTED with real external execution evidence "
            "(template/NOT_EXECUTED placeholders are not evidence)"
        )
    if bundle.get("fabricated_placeholder") is not False:
        errors.append("fabricated_placeholder must be false")
    env = bundle.get("environment")
    if not isinstance(env, dict):
        errors.append("environment must be an object")
    else:
        for key in ("independent_driver_host", "real_network", "target_hardware_baseline"):
            if env.get(key) is not True:
                errors.append(f"environment.{key} must be true")
        for key in ("driver_host", "target_hardware", "go_version", "network_topology", "tls_mode", "proxy_mode"):
            if bad_placeholder(env.get(key)):
                errors.append(f"environment.{key} is missing or placeholder")
    scenarios = bundle.get("scenarios")
    seen: Dict[str, Dict[str, Any]] = {}
    if not isinstance(scenarios, list):
        errors.append("scenarios must be a list")
    else:
        for idx, sc in enumerate(scenarios):
            label = f"scenarios[{idx}]"
            if not isinstance(sc, dict):
                errors.append(f"{label} must be an object")
                continue
            sid = sc.get("id")
            if not isinstance(sid, str) or not sid.strip():
                errors.append(f"{label}.id is missing")
                continue
            seen[sid] = sc
            if sc.get("status") != "PASS":
                errors.append(f"{label} ({sid}) status must be PASS")
            artifacts = sc.get("raw_artifacts")
            if not isinstance(artifacts, list) or not artifacts:
                errors.append(f"{label} ({sid}) raw_artifacts must be a non-empty list")
            else:
                for aidx, art in enumerate(artifacts):
                    if not isinstance(art, dict):
                        errors.append(f"{label}.raw_artifacts[{aidx}] must be an object")
                        continue
                    path = art.get("path")
                    digest = art.get("sha256")
                    if bad_placeholder(path):
                        errors.append(f"{label}.raw_artifacts[{aidx}].path is missing/placeholder")
                    if not isinstance(digest, str) or not SHA_RE.match(digest):
                        errors.append(f"{label}.raw_artifacts[{aidx}].sha256 must be 64 lowercase hex")
            if "checks" in sc and not isinstance(sc["checks"], dict):
                errors.append(f"{label} ({sid}) checks must be an object")
    for sid in REQUIRED_SCENARIOS:
        if sid not in seen:
            errors.append(f"missing required external scenario: {sid}")
    signoff = bundle.get("signoff")
    if not isinstance(signoff, dict):
        errors.append("signoff must be an object")
    else:
        if bad_placeholder(signoff.get("independent_reviewer")):
            errors.append("signoff.independent_reviewer is missing or placeholder")
        if bad_placeholder(signoff.get("release_owner")):
            errors.append("signoff.release_owner is missing or placeholder")
        if signoff.get("decision") not in ("GO", "NO-GO"):
            errors.append("signoff.decision must be GO or NO-GO")
        if parse_iso(signoff.get("date")) is None:
            errors.append("signoff.date must be an ISO timestamp/date")
        material_hash = signoff.get("materials_manifest_sha256")
        if not isinstance(material_hash, str) or not SHA_RE.match(material_hash):
            errors.append("signoff.materials_manifest_sha256 must be 64 lowercase hex")
        if signoff.get("decision") == "NO-GO":
            errors.append("signoff.decision is NO-GO; release remains blocked")
    rollback = bundle.get("rollback")
    if not isinstance(rollback, dict):
        errors.append("rollback must be an object")
    else:
        if bad_placeholder(rollback.get("drill_ref")):
            errors.append("rollback.drill_ref is missing or placeholder")
        if bad_placeholder(rollback.get("trigger_evidence_ref")):
            errors.append("rollback.trigger_evidence_ref is missing or placeholder")
    if not isinstance(bundle.get("notes"), str) or not bundle.get("notes", "").strip():
        errors.append("notes must describe the external execution/observation")
    return errors


def self_test() -> None:
    artifact = {"path": "artifacts/driver-10k.json", "sha256": "a" * 64}
    good = {
        "schema_version": 1,
        "status": "EXECUTED",
        "fabricated_placeholder": False,
        "environment": {
            "independent_driver_host": True,
            "real_network": True,
            "target_hardware_baseline": True,
            "driver_host": "independent-host-1",
            "target_hardware": "target-machine-spec",
            "go_version": "go1.27.5",
            "network_topology": "cross-host-vlan",
            "tls_mode": "wss-mtls-sni",
            "proxy_mode": "nginx",
        },
        "scenarios": [
            {"id": sid, "status": "PASS", "raw_artifacts": [artifact], "checks": {"errors": 0}}
            for sid in REQUIRED_SCENARIOS
        ],
        "signoff": {
            "independent_reviewer": "reviewer-role",
            "release_owner": "release-owner-role",
            "decision": "GO",
            "date": "2027-01-01",
            "materials_manifest_sha256": "b" * 64,
        },
        "rollback": {
            "drill_ref": "testdata/bench/p0-rollback-drill-2027-01-01",
            "trigger_evidence_ref": "docs/performance/slo_decision_2026-12-29.md",
        },
        "notes": "external validation notes",
    }
    assert validate_bundle(good) == [], validate_bundle(good)
    bad = dict(good)
    bad["status"] = "NOT_EXECUTED"
    errs = validate_bundle(bad)
    assert any("status" in e for e in errs), errs
    missing = dict(good)
    missing["scenarios"] = good["scenarios"][:2]
    errs = validate_bundle(missing)
    assert any("missing required external scenario" in e for e in errs), errs
    placeholder = dict(good)
    placeholder["environment"] = dict(good["environment"], independent_driver_host=False)
    errs = validate_bundle(placeholder)
    assert any("independent_driver_host" in e for e in errs), errs
    badhash = dict(good)
    badhash["scenarios"] = [dict(s, raw_artifacts=[{"path": "x", "sha256": "bad"}]) for s in good["scenarios"]]
    errs = validate_bundle(badhash)
    assert any("sha256" in e for e in errs), errs
    assistant = dict(good)
    assistant["signoff"] = dict(good["signoff"], independent_reviewer="assistant")
    errs = validate_bundle(assistant)
    assert any("independent_reviewer" in e for e in errs), errs
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "e.json"
        p.write_text(json.dumps(good), encoding="utf-8")
        assert json.loads(p.read_text(encoding="utf-8"))["status"] == "EXECUTED"
    print("P0-EXTERNAL-EVIDENCE-CHECK SELF-TEST OK (no repository writes, no sign-off)")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", default="")
    parser.add_argument("--template", default=DEFAULT_TEMPLATE)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        return 0
    repo = Path(__file__).resolve().parents[2]
    path = Path(args.evidence) if args.evidence else repo / args.template
    if not path.is_file():
        print(f"EXTERNAL EVIDENCE MISSING: {path} (B17/B18 remain BLOCKED)")
        return 1
    try:
        bundle = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"EXTERNAL EVIDENCE INVALID JSON: {exc}")
        return 1
    errors = validate_bundle(bundle)
    if errors:
        for idx, err in enumerate(errors, start=1):
            print(f"  {idx}. {err}")
        print(
            f"EXTERNAL EVIDENCE INCOMPLETE: {len(errors)} blocker(s) "
            "(B17/B18 remain BLOCKED)"
        )
        return 1
    print(
        "EXTERNAL EVIDENCE VALID (structure only): review manually; "
        "repository scripts do not sign off"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
