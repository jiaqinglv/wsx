#!/usr/bin/env python3
"""Validate P4 gray-window evidence for B14 (read-only governance aid).

Checks an explicit JSON evidence bundle for the P4 proposal 4.3 gray-window
criteria: at least two release windows and at least 14 calendar days of
default-switch operation, with per-window metrics, no rollback triggers and
required archived references (config, timeline, metrics, rollback drill).
It never fabricates dates/measurements, never writes files (except --self-test
temporary fixtures) and never signs off.

Usage:
  python3 .github/scripts/p0_gray_window_check.py --self-test
  python3 .github/scripts/p0_gray_window_check.py --evidence PATH
  python3 .github/scripts/p0_gray_window_check.py --dry-run
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_TEMPLATE = "docs/performance/design_reviews/p4_gray_window_evidence_template_2027-01-01.json"
MIN_WINDOWS = 2
MIN_DAYS = 14
REQUIRED_METRICS = (
    "error_rate_pct",
    "p99_ms",
    "rss_kb_peak",
    "goroutines_peak",
    "fd_after",
    "slow_consumer_failures",
)
REQUIRED_REFS = ("config", "timeline", "metrics", "rollback_drill")


def parse_time(value: Any) -> Optional[_dt.datetime]:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        text = value.strip().replace("Z", "+00:00")
        dt = _dt.datetime.fromisoformat(text)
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
            "status must be EXECUTED with real production gray-window evidence "
            "(template/NOT_EXECUTED placeholders are not evidence)"
        )
    if bundle.get("fabricated_placeholder") is not False:
        errors.append("fabricated_placeholder must be false")
    windows = bundle.get("release_windows")
    if not isinstance(windows, list):
        errors.append("release_windows must be a list")
        return errors
    if len(windows) >= MIN_WINDOWS:
        ids = [w.get("id") for w in windows if isinstance(w, dict) and w.get("id")]
        if len(set(ids)) < MIN_WINDOWS:
            errors.append("at least two distinct release window ids are required")
    else:
        errors.append(f"at least {MIN_WINDOWS} release windows are required")
    span_days = 0.0
    earliest: Optional[_dt.datetime] = None
    latest: Optional[_dt.datetime] = None
    for idx, w in enumerate(windows):
        label = f"release_windows[{idx}]"
        if not isinstance(w, dict):
            errors.append(f"{label} must be an object")
            continue
        start = parse_time(w.get("start"))
        end = parse_time(w.get("end"))
        if start is None or end is None:
            errors.append(f"{label} start/end must be ISO timestamps")
        elif end <= start:
            errors.append(f"{label} end must be after start")
        else:
            if earliest is None or start < earliest:
                earliest = start
            if latest is None or end > latest:
                latest = end
        if w.get("defaults_unchanged") is not True:
            errors.append(f"{label} defaults_unchanged must be true")
        if w.get("rollback_triggered") is not False:
            errors.append(f"{label} rollback_triggered must be false")
        breaches = w.get("trigger_breaches")
        if breaches not in ([], None):
            errors.append(f"{label} trigger_breaches must be empty")
        metrics = w.get("metrics")
        if not isinstance(metrics, dict):
            errors.append(f"{label} metrics must be an object")
        else:
            for key in REQUIRED_METRICS:
                val = metrics.get(key)
                if not isinstance(val, (int, float)):
                    errors.append(f"{label} metrics.{key} must be numeric")
        refs = w.get("evidence_refs")
        if not isinstance(refs, dict):
            errors.append(f"{label} evidence_refs must be an object")
        else:
            for key in REQUIRED_REFS:
                if not isinstance(refs.get(key), str) or not refs.get(key).strip():
                    errors.append(f"{label} evidence_refs.{key} is missing")
    if earliest is not None and latest is not None:
        span_days = (latest - earliest).total_seconds() / 86400.0
        if span_days < MIN_DAYS:
            errors.append(
                f"gray window span {span_days:.2f} days < required {MIN_DAYS} days"
            )
    if bundle.get("observations") in (None, "", [], {}):
        errors.append("observations must record the gray-window observation notes")
    if bundle.get("rollback_drill_ref") in (None, ""):
        errors.append("rollback_drill_ref is required")
    if bundle.get("signed_off_by") not in (None, ""):
        errors.append("validator must not contain or accept generated sign-off")
    return errors


def self_test() -> None:
    template = {
        "schema_version": 1,
        "status": "NOT_EXECUTED",
        "fabricated_placeholder": False,
        "release_windows": [],
        "observations": "",
        "rollback_drill_ref": "",
        "signed_off_by": None,
    }
    errs = validate_bundle(template)
    assert any("status" in e for e in errs), errs
    good_window = {
        "id": "window-1",
        "start": "2027-01-01T00:00:00Z",
        "end": "2027-01-08T00:00:00Z",
        "defaults_unchanged": True,
        "rollback_triggered": False,
        "trigger_breaches": [],
        "metrics": {k: 1 for k in REQUIRED_METRICS},
        "evidence_refs": {k: "ref" for k in REQUIRED_REFS},
    }
    good = dict(template)
    good["status"] = "EXECUTED"
    good["release_windows"] = [
        dict(good_window),
        dict(good_window, id="window-2", start="2027-01-09T00:00:00Z", end="2027-01-16T00:00:00Z"),
    ]
    good["observations"] = "observed 14+ days"
    good["rollback_drill_ref"] = "testdata/bench/p0-rollback-drill-2027-01-01"
    assert validate_bundle(good) == [], validate_bundle(good)
    short = dict(good)
    short["release_windows"] = [
        dict(good_window, end="2027-01-02T00:00:00Z"),
        dict(good_window, id="window-2", start="2027-01-03T00:00:00Z", end="2027-01-05T00:00:00Z"),
    ]
    errs = validate_bundle(short)
    assert any("span" in e for e in errs), errs
    one_window = dict(good)
    one_window["release_windows"] = [dict(good_window)]
    errs = validate_bundle(one_window)
    assert any("release windows" in e for e in errs), errs
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "e.json"
        p.write_text(json.dumps(good), encoding="utf-8")
        assert json.loads(p.read_text(encoding="utf-8"))["status"] == "EXECUTED"
    print("P0-GRAY-WINDOW-CHECK SELF-TEST OK (no repository writes, no sign-off)")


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
    evidence_path = Path(args.evidence) if args.evidence else repo / args.template
    if not evidence_path.is_file():
        print(f"GRAY-WINDOW EVIDENCE MISSING: {evidence_path} (B14 remains BLOCKED)")
        return 1
    try:
        bundle = json.loads(evidence_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"GRAY-WINDOW EVIDENCE INVALID JSON: {exc}")
        return 1
    errors = validate_bundle(bundle)
    if errors:
        for idx, err in enumerate(errors, start=1):
            print(f"  {idx}. {err}")
        print(f"GRAY-WINDOW INCOMPLETE: {len(errors)} blocker(s) (B14 remains BLOCKED)")
        return 1
    print("GRAY-WINDOW EVIDENCE VALID: local validation only; B14 still needs four-role review/sign-off")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
