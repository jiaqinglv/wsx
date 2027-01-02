#!/usr/bin/env python3
"""Extract steady-state statistical windows from a P0 gate scenario run.

Parses the server's periodic SERVER_SNAPSHOT lines (stats-interval snapshots)
and driver stage summary to split a full-window run into a warmup period and
two steady windows (default 30s warmup + 2 x 300s windows), computing
goroutine/RSS/heap/FD min/max/mean/median and drift for each window.

This is a repository-side local analysis helper only. It does not run load
tests, does not alter measurements and is not external review or sign-off.

Usage:
  python3 .github/scripts/p0_window_analysis.py --self-test
  python3 .github/scripts/p0_window_analysis.py --run-dir DIR/
  python3 .github/scripts/p0_window_analysis.py --run-dir DIR/ --output out.json
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_WARMUP_SECONDS = 30
DEFAULT_WINDOW_SECONDS = 300
MIN_SNAPSHOT_COVERAGE = 0.9

KV_RE = re.compile(r"([A-Za-z0-9_]+)=([^\s]+)")


def parse_snapshots(server_txt: Path) -> List[Dict[str, str]]:
    snapshots: List[Dict[str, str]] = []
    if not server_txt.is_file():
        return snapshots
    for line in server_txt.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.startswith("SERVER_SNAPSHOT "):
            continue
        kv = dict(KV_RE.findall(line))
        if "uptime_ms" in kv:
            snapshots.append(kv)
    return snapshots


def parse_int(mapping: Dict[str, str], key: str) -> Optional[int]:
    raw = mapping.get(key)
    if raw is None:
        return None
    try:
        return int(float(raw))
    except ValueError:
        return None


def summarize_metric(
    samples: List[Tuple[int, float]], window_start_ms: int, window_end_ms: int
) -> Dict[str, Any]:
    values = [v for _, v in samples]
    if not values:
        return {"samples": 0}
    first = values[0]
    last = values[-1]
    monotonic_increases = sum(
        1 for a, b in zip(values, values[1:]) if b > a
    )
    return {
        "samples": len(values),
        "min": min(values),
        "max": max(values),
        "mean": round(statistics.fmean(values), 3),
        "median": statistics.median(values),
        "first": first,
        "last": last,
        "delta": round(last - first, 3),
        "delta_pct": (round((last - first) / first * 100.0, 4) if first else None),
        "monotonic_increase_ratio": (
            round(monotonic_increases / max(1, len(values) - 1), 4)
            if len(values) > 1
            else 0.0
        ),
        "window_start_ms": window_start_ms,
        "window_end_ms": window_end_ms,
    }


def split_windows(
    snapshots: List[Dict[str, str]],
    target: int,
    warmup_seconds: int = DEFAULT_WARMUP_SECONDS,
    window_seconds: int = DEFAULT_WINDOW_SECONDS,
) -> Dict[str, Any]:
    if target <= 0:
        return {"error": "target must be positive"}
    steady: List[Tuple[int, Dict[str, str]]] = []
    for snap in snapshots:
        ts = parse_int(snap, "uptime_ms")
        clients = parse_int(snap, "server_clients")
        if ts is None or clients is None:
            continue
        if clients == target:
            steady.append((ts, snap))
    if not steady:
        return {
            "error": "no steady-state snapshots with server_clients == target",
            "target": target,
            "snapshot_count": len(snapshots),
        }
    # Snapshots are written in chronological order; keep only the full-client
    # steady interval from first to last matching snapshot.
    steady_start = steady[0][0]
    steady_end = steady[-1][0]
    warmup_end = steady_start + warmup_seconds * 1000
    w1_start = warmup_end
    w1_end = w1_start + window_seconds * 1000
    w2_start = w1_end
    w2_end = w2_start + window_seconds * 1000
    required_end = w2_end
    span_seconds = (steady_end - steady_start) / 1000.0
    available_seconds = (steady_end - steady_start - warmup_seconds * 1000) / 1000.0

    def collect(metric: str) -> Dict[str, Any]:
        samples: List[Tuple[int, float]] = []
        for ts, snap in steady:
            val = parse_int(snap, metric)
            if val is not None:
                samples.append((ts, float(val)))
        return samples

    metrics = {
        "goroutines": collect("goroutines"),
        "rss_kb": collect("rss_kb"),
        "heap_kb": collect("heap_kb"),
        "fds": collect("fds"),
    }

    def window_samples(samples: List[Tuple[int, float]], start: int, end: int) -> List[Tuple[int, float]]:
        return [(ts, v) for ts, v in samples if start <= ts <= end]

    windows: Dict[str, Any] = {}
    for name, start, end in (("window1", w1_start, w1_end), ("window2", w2_start, w2_end)):
        expected = max(1, int(window_seconds * 1000 / 2000))
        entry: Dict[str, Any] = {
            "start_ms": start,
            "end_ms": end,
            "required_seconds": window_seconds,
            "actual_seconds": round(
                (min(end, steady_end) - max(start, steady_start)) / 1000.0, 3
            ),
            "metrics": {},
        }
        for metric, samples in metrics.items():
            ws = window_samples(samples, start, end)
            summary = summarize_metric(ws, start, end)
            summary["coverage_ratio"] = round(summary.get("samples", 0) / expected, 4)
            entry["metrics"][metric] = summary
        windows[name] = entry

    w1_ok = windows["window1"]["actual_seconds"] >= window_seconds
    w2_ok = windows["window2"]["actual_seconds"] >= window_seconds
    coverage_ok = all(
        windows[w]["metrics"][m]["coverage_ratio"] >= MIN_SNAPSHOT_COVERAGE
        for w in ("window1", "window2")
        for m in ("goroutines", "rss_kb", "fds")
        if windows[w]["metrics"][m].get("samples", 0) >= 0
    )
    rss_w1 = windows["window1"]["metrics"]["rss_kb"].get("median")
    rss_w2 = windows["window2"]["metrics"]["rss_kb"].get("median")
    rss_delta_pct = None
    if rss_w1 and rss_w2 is not None:
        rss_delta_pct = round((rss_w2 - rss_w1) / rss_w1 * 100.0, 4)
    notes: List[str] = []
    if span_seconds < 1830:
        notes.append(
            "30-minute monotonic-growth Soak window (>=1830s steady) is not covered by this run"
        )
    return {
        "target": target,
        "warmup_seconds": warmup_seconds,
        "window_seconds": window_seconds,
        "snapshot_count": len(snapshots),
        "steady_snapshot_count": len(steady),
        "steady_start_ms": steady_start,
        "steady_end_ms": steady_end,
        "steady_span_seconds": round(span_seconds, 3),
        "available_after_warmup_seconds": round(available_seconds, 3),
        "required_end_ms": required_end,
        "windows": windows,
        "checks": {
            "window1_full": w1_ok,
            "window2_full": w2_ok,
            "snapshot_coverage_ok": coverage_ok,
            "rss_window2_median_delta_pct": rss_delta_pct,
            "rss_stable_5pct": (
                rss_delta_pct is not None and rss_delta_pct <= 5.0
            ),
            "thirty_minute_growth_check_covered": span_seconds >= 1830,
        },
        "notes": notes,
    }


def load_driver_summary(run_dir: Path) -> Dict[str, Any]:
    path = run_dir / "driver.json"
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    stages = data.get("stages") or []
    stage = stages[-1] if stages and isinstance(stages[-1], dict) else {}
    final = data.get("final") if isinstance(data.get("final"), dict) else {}
    metrics = {
        key: stage.get(key)
        for key in (
            "echo_p50_us",
            "echo_p95_us",
            "echo_p99_us",
            "bcast_p50_us",
            "bcast_p95_us",
            "bcast_p99_us",
            "echo_complete_pct",
            "bcast_complete_pct",
            "echo_errs",
            "parse_errs",
            "bcast_errors",
        )
        if key in stage
    }
    return {
        "stages": [
            {
                "target": s.get("target"),
                "connected": s.get("connected"),
                "status": s.get("status"),
                "reason": s.get("reason"),
                "hold_ms": s.get("hold_ms"),
                "resources": s.get("resources") if isinstance(s.get("resources"), dict) else None,
            }
            for s in stages
            if isinstance(s, dict)
        ],
        "stage_metrics": metrics,
        "final": {
            k: final.get(k)
            for k in (
                "connect_errors",
                "auth_send_errors",
                "callback_errors",
                "stop_reason",
            )
            if k in final
        },
        "note": (
            "driver stage latency/complete metrics cover the whole hold "
            "(including warmup); server snapshots provide the steady-window "
            "resource statistics"
        ),
    }


def analyze_run(
    run_dir: Path,
    target: int,
    warmup_seconds: int = DEFAULT_WARMUP_SECONDS,
    window_seconds: int = DEFAULT_WINDOW_SECONDS,
) -> Dict[str, Any]:
    snapshots = parse_snapshots(run_dir / "server.txt")
    result = split_windows(snapshots, target, warmup_seconds, window_seconds)
    result["run_dir"] = "<RUN_DIR>"
    result["driver"] = load_driver_summary(run_dir)
    result["disclaimer"] = (
        "Local loopback steady-window analysis only; NOT external review, "
        "certification, sign-off or complete P0 baseline."
    )
    return result


def self_test() -> None:
    snaps: List[Dict[str, str]] = []
    for i in range(0, 700, 2):
        ts = i * 1000
        clients = 10000 if i >= 4 and i <= 660 else 0
        snaps.append(
            {
                "uptime_ms": str(ts),
                "goroutines": str(20000 + (i if i < 350 else 0)),
                "rss_kb": str(500000 + i),
                "heap_kb": str(300000 + i),
                "fds": "10008",
                "server_clients": str(clients),
            }
        )
    res = split_windows(snaps, 10000, 30, 300)
    assert res["checks"]["window1_full"], res
    assert res["checks"]["window2_full"], res
    assert res["checks"]["snapshot_coverage_ok"], res
    assert res["checks"]["thirty_minute_growth_check_covered"] is False
    assert res["windows"]["window1"]["metrics"]["goroutines"]["samples"] > 100
    assert res["windows"]["window2"]["metrics"]["rss_kb"]["median"] > 500000
    assert "error" in split_windows(snaps, 20000)
    assert "error" in split_windows(snaps, 0)
    assert parse_int({"a": "3"}, "a") == 3
    assert parse_int({"a": "x"}, "a") is None
    print("P0-WINDOW-ANALYSIS SELF-TEST OK (no subprocesses, no filesystem writes)")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", default="")
    parser.add_argument("--target", type=int, default=0)
    parser.add_argument("--warmup-seconds", type=int, default=DEFAULT_WARMUP_SECONDS)
    parser.add_argument("--window-seconds", type=int, default=DEFAULT_WINDOW_SECONDS)
    parser.add_argument("--output", default="")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        return 0
    if not args.run_dir:
        raise SystemExit("--run-dir is required (or use --self-test)")
    if args.warmup_seconds < 0 or args.window_seconds <= 0:
        raise SystemExit("--warmup-seconds must be >=0 and --window-seconds >0")
    run_dir = Path(args.run_dir).resolve()
    target = args.target
    if target <= 0:
        driver_path = run_dir / "driver.json"
        if driver_path.is_file():
            try:
                data = json.loads(driver_path.read_text(encoding="utf-8"))
                stages = data.get("stages") or []
                if stages and isinstance(stages[-1], dict):
                    target = int(stages[-1].get("target") or 0)
            except (OSError, json.JSONDecodeError, ValueError):
                target = 0
    if target <= 0:
        raise SystemExit("--target is required when driver.json has no stage target")
    result = analyze_run(run_dir, target, args.warmup_seconds, args.window_seconds)
    text = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.output:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    if "error" in result:
        return 2
    if not (
        result["checks"]["window1_full"]
        and result["checks"]["window2_full"]
        and result["checks"]["snapshot_coverage_ok"]
    ):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
