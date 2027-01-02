#!/usr/bin/env python3
"""Run the writer-pool slow-consumer matrix with independent server/client processes.

Default matrix: slow-consumer ratio 0/1/5/10% x writer_pool workers 1/4/8/16
(16 sequential cases, pool track by default). Use `--write-model perconn` to run
the default/per-connection track, or `--write-model both` for an aligned
perconn-vs-pool comparison (32 cases, distinguishable case ids). For every case:

  1. starts `scripts/loadtest -role server ... -write-model <pool|perconn>`
     with `-write-workers N` for the pool track
     on its own loopback port with an independent JSON/TXT output path;
  2. waits until the server emits SERVER_CONFIG (startup marker);
  3. runs `scripts/loadtest -role client ... -mode ramp ...` with the slow
     consumer flags for that case;
  4. gracefully stops the server (SIGINT by default, or -server-duration based);
  5. validates driver and server JSON reports (fast cohort completeness, zero
     errors / queue-full / writer errors / force-close, goroutine/RSS bounds and
     post-stop cleanup) and writes summary.json + report.md.

Only flags already present in scripts/loadtest are used. The script uses the
Python 3 standard library only. Run `--help` for options and `--dry-run` to print
the command plan and run built-in self-tests without starting any processes.
"""

from __future__ import annotations

import argparse
import copy
import datetime
import json
import math
import os
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


DEFAULT_RATIOS = "0,1,5,10"
DEFAULT_WORKERS = "1,4,8,16"
DEFAULT_OUTPUT_DIR = "testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29"
DEFAULT_CONFIG = ""


class Checker:
    def __init__(self, label: str) -> None:
        self.label = label
        self.errors: List[str] = []

    def fail(self, msg: str) -> None:
        self.errors.append(msg)

    def require(self, cond: bool, msg: str) -> bool:
        if not cond:
            self.fail(msg)
        return cond

    def get(self, obj: Any, path: str, default: Any = None, required: bool = True) -> Any:
        cur = obj
        for key in path.split("."):
            if isinstance(cur, dict) and key in cur:
                cur = cur[key]
                continue
            if required:
                self.fail(f"missing field {path!r} in JSON report")
            return default
        return cur

    def require_zero(self, obj: Any, path: str, desc: Optional[str] = None) -> Any:
        val = self.get(obj, path)
        if val is None:
            return val
        self.require(
            isinstance(val, (int, float)) and val == 0,
            f"{desc or path} must be 0, got {val!r} (field {path})",
        )
        return val

    def require_le(self, obj: Any, path: str, limit: float, desc: Optional[str] = None) -> Any:
        val = self.get(obj, path)
        if val is None:
            return val
        self.require(
            isinstance(val, (int, float)) and val <= limit,
            f"{desc or path} must be <= {limit}, got {val!r} (field {path})",
        )
        return val

    def require_stop_err_ok(self, obj: Any, path: str) -> Any:
        val = self.get(obj, path)
        if val is None:
            return val
        text = str(val).strip()
        self.require(
            text in ("", "nil", "<nil>", "null", "None"),
            f"stop error must be nil, got {val!r} (field {path})",
        )
        return val

    @staticmethod
    def pct(recv: Any, expected: Any) -> float:
        if not expected:
            return 100.0
        value = float(recv) * 100.0 / float(expected)
        return 100.0 if value > 100.0 else value

    def check_completeness(
        self,
        obj: Any,
        recv_path: str,
        expected_path: str,
        label: str,
        min_pct: float,
    ) -> None:
        recv = self.get(obj, recv_path)
        expected = self.get(obj, expected_path)
        if recv is None or expected is None:
            return
        if expected == 0:
            self.fail(
                f"{label} expected count is 0 (field {expected_path}); "
                f"gate cannot verify delivery"
            )
            return
        value = self.pct(recv, expected)
        self.require(
            value >= min_pct,
            f"{label} completeness {value:.4f}% < {min_pct}% "
            f"({recv_path}={recv}, {expected_path}={expected})",
        )

    def check_goroutines(self, obj: Any, path: str, max_peak: int) -> Any:
        val = self.get(obj, path)
        if val is None:
            return val
        self.require(
            isinstance(val, (int, float)) and val > 0,
            f"goroutine peak metric invalid: {val!r} (field {path})",
        )
        if isinstance(val, (int, float)) and val > 0:
            self.require(
                val <= max_peak,
                f"goroutine peak {val} > {max_peak} (field {path})",
            )
        return val

    def check_rss(self, obj: Any, path: str, max_peak_kb: int) -> Any:
        val = self.get(obj, path)
        if val is None:
            return val
        self.require(
            isinstance(val, (int, float)) and val > 0,
            f"RSS peak metric missing/zero: {val!r} (field {path})",
        )
        if isinstance(val, (int, float)) and val > 0:
            self.require(
                val <= max_peak_kb,
                f"RSS peak {val} KB > {max_peak_kb} KB (field {path})",
            )
        return val


def parse_int_list(raw: str, name: str) -> List[int]:
    values: List[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            values.append(int(token))
        except ValueError as exc:
            raise SystemExit(f"{name}: invalid integer token {token!r} in {raw!r}") from exc
    if not values:
        raise SystemExit(f"{name}: must not be empty")
    if len(set(values)) != len(values):
        raise SystemExit(f"{name}: duplicate values in {raw!r}")
    return values


def parse_stages(raw: str, clients: int) -> List[int]:
    raw = raw.strip() if raw else str(clients)
    stages = parse_int_list(raw, "--stages")
    if any(v <= 0 for v in stages):
        raise SystemExit("--stages: targets must be positive")
    for prev, cur in zip(stages, stages[1:]):
        if cur <= prev:
            raise SystemExit(f"--stages: must be strictly increasing, got {cur} after {prev}")
    return stages


def ratio_str(ratio_pct: int) -> str:
    return format(ratio_pct / 100.0, ".10g")


def resolve_write_models(value: str) -> List[str]:
    if value == "both":
        return ["pool", "perconn"]
    if value in ("pool", "perconn"):
        return [value]
    raise SystemExit(f"--write-model: unsupported value {value!r}")


def case_id_for(model: str, ratio_pct: int, workers: int) -> str:
    base = f"r{ratio_pct:02d}-w{workers}"
    if model == "pool":
        return base
    return f"{model}-{base}"


def build_cases(args: argparse.Namespace) -> List[Dict[str, Any]]:
    ratios = parse_int_list(args.ratios, "--ratios")
    workers = parse_int_list(args.workers, "--workers")
    models = resolve_write_models(getattr(args, "write_model", "pool"))
    for r in ratios:
        if r < 0 or r >= 100:
            raise SystemExit(f"--ratios: values must be in [0,100), got {r}")
    for w in workers:
        if w <= 0 or w > 64:
            raise SystemExit(f"--workers: values must be in [1,64], got {w}")
    stages = parse_stages(args.stages, args.clients)
    cases: List[Dict[str, Any]] = []
    idx = 0
    for r in ratios:
        for w in workers:
            for model in models:
                port = args.base_port + idx * args.port_stride
                if port <= 0 or port > 65535:
                    raise SystemExit(f"port out of range for case index {idx}: {port}")
                cases.append(
                    {
                        "index": idx,
                        "id": case_id_for(model, r, w),
                        "write_model": model,
                        "ratio_pct": r,
                        "ratio": r / 100.0,
                        "workers": w,
                        "port": port,
                        "stages": list(stages),
                        "slow_mode": "none" if r == 0 else args.slow_consumer_mode,
                        "dir": None,
                    }
                )
                idx += 1
    return cases


def resolve_repo_root(args: argparse.Namespace) -> Path:
    if args.repo_root:
        return Path(args.repo_root).resolve()
    return Path(__file__).resolve().parents[2]


def resolve_output_dir(args: argparse.Namespace, repo_root: Path) -> Path:
    p = Path(args.output_dir)
    if not p.is_absolute():
        p = repo_root / p
    return p.resolve()


def resolve_binary(args: argparse.Namespace, repo_root: Path) -> Optional[Path]:
    if not args.loadtest_bin:
        return None
    p = Path(args.loadtest_bin)
    if not p.is_absolute():
        p = repo_root / p
    return p.resolve()


def build_server_command(
    binary: str,
    args: argparse.Namespace,
    case: Dict[str, Any],
    server_json: Path,
) -> List[str]:
    cmd = [
        binary,
        "-role",
        "server",
        "-profile",
        args.profile,
    ]
    if args.config:
        cmd += ["-config", args.config]
    write_model = case.get("write_model", "pool")
    cmd += [
        "-listen",
        f"127.0.0.1:{case['port']}",
        "-stats-interval",
        args.stats_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-write-model",
        write_model,
    ]
    if write_model == "pool":
        cmd += ["-write-workers", str(case["workers"])]
    cmd += ["-out", str(server_json)]
    if args.server_duration:
        cmd += ["-server-duration", args.server_duration]
    return cmd


def build_driver_command(
    binary: str,
    args: argparse.Namespace,
    case: Dict[str, Any],
    driver_json: Path,
) -> List[str]:
    cmd = [
        binary,
        "-role",
        "client",
        "-profile",
        args.profile,
    ]
    if args.config:
        cmd += ["-config", args.config]
    cmd += [
        "-server-url",
        f"ws://127.0.0.1:{case['port']}/",
        "-mode",
        "ramp",
        "-stages",
        ",".join(str(x) for x in case["stages"]),
        "-hold",
        args.hold,
        "-send-interval",
        args.send_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-ramp-workers",
        str(args.ramp_workers),
        "-echo-payload-size",
        str(args.echo_payload_size),
        "-broadcast-payload-size",
        str(args.broadcast_payload_size),
    ]
    if args.slow_echo_payload_size > 0:
        cmd += ["-slow-echo-payload-size", str(args.slow_echo_payload_size)]
    if args.source_ips:
        cmd += ["-source-ips", args.source_ips]
    if case["ratio_pct"] == 0:
        cmd += ["-slow-consumer-mode", "none", "-slow-consumer-ratio", "0"]
    else:
        cmd += [
            "-slow-consumer-mode",
            case["slow_mode"],
            "-slow-consumer-ratio",
            ratio_str(case["ratio_pct"]),
        ]
        if case["slow_mode"] == "slow":
            cmd += ["-slow-consumer-delay", args.slow_consumer_delay]
    cmd += ["-out", str(driver_json)]
    return cmd


def gate_limits(args: argparse.Namespace, case: Dict[str, Any]) -> Dict[str, Any]:
    max_stage = max(case["stages"])
    server_gor = args.max_server_goroutines_peak
    if server_gor <= 0:
        server_gor = 2 * max_stage + 2000
    driver_gor = args.max_driver_goroutines_peak
    if driver_gor <= 0:
        driver_gor = 6 * max_stage + 2000
    return {
        "max_server_goroutines_peak": server_gor,
        "max_driver_goroutines_peak": driver_gor,
        "max_server_rss_peak_kb": args.max_server_rss_peak_kb,
        "max_driver_rss_peak_kb": args.max_driver_rss_peak_kb,
        "max_goroutines_after": args.max_goroutines_after,
        "max_fds_after": args.max_fds_after,
    }


def validate_reports(
    case: Dict[str, Any],
    driver_report: Optional[Dict[str, Any]],
    driver_rc: Optional[int],
    server_report: Optional[Dict[str, Any]],
    server_rc: Optional[int],
    args: argparse.Namespace,
    extra_errors: Optional[List[str]] = None,
) -> List[str]:
    c = Checker(case["id"])
    if extra_errors:
        for err in extra_errors:
            c.fail(err)
    limits = gate_limits(args, case)

    c.require(driver_rc == 0, f"loadtest driver exit code {driver_rc!r} != 0")
    c.require(server_rc == 0, f"loadtest server exit code {server_rc!r} != 0")

    # ---- driver (client ramp) report ----
    if driver_report is None:
        c.fail("driver JSON report missing or unreadable")
    else:
        c.require(
            driver_report.get("role") == "client",
            f"driver report role {driver_report.get('role')!r} != 'client'",
        )
        c.require(
            driver_report.get("mode") == "ramp",
            f"driver report mode {driver_report.get('mode')!r} != 'ramp'",
        )
        stages = c.get(driver_report, "stages")
        if not stages:
            c.fail("driver ramp report has no stages")
        else:
            got_targets = [st.get("target") for st in stages if isinstance(st, dict)]
            if got_targets != case["stages"]:
                c.fail(f"stage targets {got_targets} != expected {case['stages']}")
            for idx, st in enumerate(stages):
                prefix = f"stages[{idx}](target={st.get('target')})"
                target = c.get(st, "target")
                connected = c.get(st, "connected")
                auth_ok = c.get(st, "auth_ok")
                if target is not None and connected is not None:
                    c.require(
                        connected == target,
                        f"{prefix}: connected {connected} != target {target}",
                    )
                if connected is not None and auth_ok is not None:
                    c.require(
                        auth_ok >= connected,
                        f"{prefix}: auth_ok {auth_ok} < connected {connected}",
                    )
                status = c.get(st, "status")
                reason = c.get(st, "reason", default="", required=False)
                c.require(
                    status == "pass",
                    f"{prefix}: status {status!r} != 'pass' (reason={reason!r})",
                )
                c.require(not reason, f"{prefix}: non-empty reason {reason!r}")
                c.require_zero(st, "ramp_errors", f"{prefix}: ramp errors")
                c.require_zero(st, "auth_errors", f"{prefix}: auth errors")
                c.require_zero(st, "echo_errs", f"{prefix}: echo errors")
                c.require_zero(st, "parse_errs", f"{prefix}: parse errors")
                c.require_zero(st, "bcast_errors", f"{prefix}: broadcast errors")
                c.check_completeness(
                    st,
                    "echo_recv",
                    "echo_sent",
                    f"{prefix} fast echo",
                    args.min_completeness,
                )
                c.check_completeness(
                    st,
                    "bcast_recv",
                    "bcast_expected",
                    f"{prefix} fast broadcast",
                    args.min_completeness,
                )

                cohorts = st.get("cohorts")
                if case["ratio_pct"] > 0:
                    if not isinstance(cohorts, dict):
                        c.fail(f"{prefix}: missing cohorts summary for slow consumers")
                    else:
                        c.require(
                            cohorts.get("mode") == case["slow_mode"],
                            f"{prefix}: cohorts mode {cohorts.get('mode')!r} != {case['slow_mode']!r}",
                        )
                        got_ratio = cohorts.get("ratio")
                        c.require(
                            isinstance(got_ratio, (int, float))
                            and abs(float(got_ratio) - case["ratio"]) <= 1e-9,
                            f"{prefix}: cohorts ratio {got_ratio!r} != {case['ratio']!r}",
                        )
                        fast = cohorts.get("fast") or {}
                        slow = cohorts.get("slow") or {}
                        expected_slow = max(1, int(math.ceil(target * case["ratio"]))) if target else 0
                        expected_fast = (target - expected_slow) if target else 0
                        if isinstance(slow, dict) and isinstance(fast, dict):
                            c.require(
                                slow.get("clients") == expected_slow,
                                f"{prefix}: slow cohort clients {slow.get('clients')!r} != expected {expected_slow}",
                            )
                            c.require(
                                fast.get("clients") == expected_fast,
                                f"{prefix}: fast cohort clients {fast.get('clients')!r} != expected {expected_fast}",
                            )
                            c.require(
                                isinstance(fast.get("clients"), int) and fast.get("clients", 0) > 0,
                                f"{prefix}: fast cohort has no clients",
                            )
                            c.require_zero(
                                fast,
                                "send_errors",
                                f"{prefix}: fast cohort send errors",
                            )
                            fast_sent = fast.get("echo_sent")
                            fast_recv = fast.get("echo_recv")
                            if not fast_sent:
                                c.fail(f"{prefix}: fast cohort echo_sent is 0; completeness unverifiable")
                            elif isinstance(fast_recv, (int, float)):
                                value = c.pct(fast_recv, fast_sent)
                                c.require(
                                    value >= args.min_completeness,
                                    f"{prefix} fast cohort echo completeness {value:.4f}% < "
                                    f"{args.min_completeness}% (fast.echo_recv={fast_recv}, "
                                    f"fast.echo_sent={fast_sent})",
                                )
                            st_bcast_recv = st.get("bcast_recv")
                            if isinstance(st_bcast_recv, (int, float)) and isinstance(
                                fast.get("bcast_recv"), (int, float)
                            ):
                                c.require(
                                    fast.get("bcast_recv") == st_bcast_recv,
                                    f"{prefix}: fast cohort bcast_recv {fast.get('bcast_recv')} "
                                    f"!= stage bcast_recv {st_bcast_recv}",
                                )

                res = st.get("resources") or {}
                c.check_goroutines(
                    res,
                    "goroutines_peak",
                    limits["max_driver_goroutines_peak"],
                )
                c.check_rss(res, "rss_peak_kb", limits["max_driver_rss_peak_kb"])

        final = c.get(driver_report, "final", required=False)
        if final is None:
            c.fail("driver report missing final section")
        else:
            c.require_zero(final, "connect_errors", "final connect errors")
            c.require_zero(final, "auth_send_errors", "final auth send errors")
            c.require_le(
                final,
                "callback_errors",
                args.max_callback_errors,
                "final callback errors",
            )
            c.require_stop_err_ok(final, "stop_err")
            stop_reason = c.get(final, "stop_reason", default="", required=False)
            c.require(not stop_reason, f"final stop_reason {stop_reason!r} is non-empty")
            c.require_zero(final, "server_clients", "server clients after stop (driver view)")
            if "clients_total" in final:
                c.require(
                    final.get("clients_total") == case["stages"][-1],
                    f"final clients_total {final.get('clients_total')} != last stage "
                    f"{case['stages'][-1]}",
                )
            c.require_le(
                final,
                "goroutines_after",
                limits["max_goroutines_after"],
                "driver goroutines after close",
            )
            c.require_le(final, "fds", limits["max_fds_after"], "driver fds after close")

    # ---- server report ----
    if server_report is None:
        c.fail("server JSON report missing or unreadable")
    else:
        c.require(
            server_report.get("role") == "server",
            f"server report role {server_report.get('role')!r} != 'server'",
        )
        srv = c.get(server_report, "server")
        if srv is not None:
            expected_model = case.get("write_model", "pool")
            c.require(
                srv.get("write_model") == expected_model,
                f"server write_model {srv.get('write_model')!r} != {expected_model!r}",
            )
            if expected_model == "pool":
                c.require(
                    srv.get("write_pool_workers") == case["workers"],
                    f"server write_pool_workers {srv.get('write_pool_workers')!r} != {case['workers']}",
                )
            expected_stop = "duration" if args.server_stop_mode == "duration" else "signal"
            c.require(
                srv.get("stop_reason") == expected_stop,
                f"server stop_reason {srv.get('stop_reason')!r} != {expected_stop!r}",
            )
            c.require_stop_err_ok(srv, "stop_err")
            c.require_zero(srv, "auth_errors", "server auth errors")
            c.require_le(
                srv,
                "server_echo_errors",
                args.max_server_echo_errors,
                "server echo errors",
            )
            c.require_le(
                srv,
                "callback_errors",
                args.max_callback_errors,
                "server callback errors",
            )
            c.require_le(
                srv,
                "broadcast_errors",
                args.max_server_broadcast_errors,
                "server broadcast errors",
            )

            stats = c.get(srv, "server_stats")
            if stats is not None:
                c.require_zero(stats, "Clients", "server clients after stop")
                c.require_zero(stats, "Spaces", "server spaces after stop")
                c.require_zero(stats, "StopRemainingClients", "server remaining clients after stop")
                c.require_zero(
                    stats,
                    "SpaceBroadcastQueueFull",
                    "space broadcast queue full",
                )
                c.require_zero(stats, "SpaceBroadcastFailed", "space broadcast failed")
                c.require_zero(stats, "BudgetAnomalies", "budget anomalies")
                c.require_zero(stats, "ForceSettledEntries", "force settled entries")
                c.require_zero(
                    stats,
                    "HeartbeatShadowMismatches",
                    "heartbeat shadow mismatches",
                )
                c.require_zero(
                    stats,
                    "SpaceManagerShadowMismatches",
                    "space manager shadow mismatches",
                )
                expected_pool_mode = "pool" if expected_model == "pool" else ""
                c.require(
                    stats.get("WriterPoolMode") == expected_pool_mode,
                    f"server_stats WriterPoolMode {stats.get('WriterPoolMode')!r} "
                    f"!= {expected_pool_mode!r}",
                )
                c.require_le(
                    stats,
                    "WriterPoolWriteErrors",
                    args.max_write_errors,
                    "writer pool write errors",
                )
                c.require_le(
                    stats,
                    "WriterPoolWriteCloseErrors",
                    args.max_write_close_errors,
                    "writer pool write close errors",
                )
                c.require_le(
                    stats,
                    "WriterPoolWriteTimeouts",
                    args.max_write_timeouts,
                    "writer pool write timeouts",
                )
                c.require_le(
                    stats,
                    "WriterPoolDrainTimeouts",
                    args.max_drain_timeouts,
                    "writer pool drain timeouts",
                )
                c.require_le(
                    stats,
                    "WriterPoolForceClosed",
                    args.max_force_closed,
                    "writer pool force closed",
                )
                c.require_zero(stats, "WriterPoolPanics", "writer pool panics")
                c.require_zero(
                    stats,
                    "WriterPoolPendingClients",
                    "writer pool pending clients after stop",
                )
                c.require_zero(
                    stats,
                    "WriterPoolOverflowWorkers",
                    "writer pool overflow workers after stop",
                )

            res = srv.get("resources") or {}
            c.check_goroutines(
                res,
                "goroutines_peak",
                limits["max_server_goroutines_peak"],
            )
            c.check_rss(res, "rss_peak_kb", limits["max_server_rss_peak_kb"])
            c.require_le(
                res,
                "goroutines_after",
                limits["max_goroutines_after"],
                "server goroutines after stop",
            )
            c.require_le(res, "fds", limits["max_fds_after"], "server fds after stop")

    return c.errors


def extract_metrics(
    case: Dict[str, Any],
    driver_report: Optional[Dict[str, Any]],
    server_report: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    metrics: Dict[str, Any] = {
        "write_model": case.get("write_model", "pool"),
        "ratio_pct": case["ratio_pct"],
        "workers": case["workers"],
        "slow_mode": case["slow_mode"],
        "client": {},
        "server": {},
    }
    if isinstance(driver_report, dict):
        stages = driver_report.get("stages") or []
        stage = stages[-1] if stages and isinstance(stages[-1], dict) else {}
        if stage:
            cohorts = stage.get("cohorts") or {}
            fast = cohorts.get("fast") or {}
            slow = cohorts.get("slow") or {}
            echo_sent = stage.get("echo_sent")
            echo_recv = stage.get("echo_recv")
            fast_echo_pct = (
                Checker.pct(fast.get("echo_recv"), fast.get("echo_sent"))
                if fast.get("echo_sent")
                else (
                    Checker.pct(echo_recv, echo_sent)
                    if case["ratio_pct"] == 0
                    else None
                )
            )
            res = stage.get("resources") or {}
            final = driver_report.get("final") or {}
            metrics["client"] = {
                "target": stage.get("target"),
                "connected": stage.get("connected"),
                "auth_ok": stage.get("auth_ok"),
                "stage_status": stage.get("status"),
                "stage_reason": stage.get("reason", ""),
                "echo_complete_pct": stage.get("echo_complete_pct"),
                "bcast_complete_pct": stage.get("bcast_complete_pct"),
                "fast_clients": fast.get("clients"),
                "slow_clients": slow.get("clients"),
                "fast_echo_sent": fast.get("echo_sent"),
                "fast_echo_recv": fast.get("echo_recv"),
                "fast_echo_complete_pct": fast_echo_pct,
                "fast_bcast_recv": fast.get("bcast_recv", stage.get("bcast_recv")),
                "slow_echo_sent": slow.get("echo_sent"),
                "slow_echo_recv": slow.get("echo_recv"),
                "slow_bcast_recv": slow.get("bcast_recv"),
                "slow_send_errors": slow.get("send_errors"),
                "echo_p50_ms": _us_to_ms(stage.get("echo_p50_us")),
                "echo_p95_ms": _us_to_ms(stage.get("echo_p95_us")),
                "echo_p99_ms": _us_to_ms(stage.get("echo_p99_us")),
                "bcast_p50_ms": _us_to_ms(stage.get("bcast_p50_us")),
                "bcast_p95_ms": _us_to_ms(stage.get("bcast_p95_us")),
                "bcast_p99_ms": _us_to_ms(stage.get("bcast_p99_us")),
                "goroutines_peak": res.get("goroutines_peak"),
                "rss_peak_kb": res.get("rss_peak_kb"),
                "goroutines_after": final.get("goroutines_after"),
                "fds_after": final.get("fds"),
                "stop_err": final.get("stop_err"),
                "callback_errors": final.get("callback_errors"),
            }
    if isinstance(server_report, dict):
        srv = server_report.get("server") or {}
        stats = srv.get("server_stats") or {}
        res = srv.get("resources") or {}
        metrics["server"] = {
            "write_model": srv.get("write_model"),
            "write_pool_workers": srv.get("write_pool_workers"),
            "writer_pool_mode": stats.get("WriterPoolMode"),
            "stop_reason": srv.get("stop_reason"),
            "stop_err": srv.get("stop_err"),
            "duration_ms": srv.get("duration_ms"),
            "clients_after": stats.get("Clients"),
            "spaces_after": stats.get("Spaces"),
            "stop_remaining_clients": stats.get("StopRemainingClients"),
            "stop_notify_dropped": stats.get("StopNotifyDropped"),
            "budget_anomalies": stats.get("BudgetAnomalies"),
            "force_settled_entries": stats.get("ForceSettledEntries"),
            "heartbeat_shadow_mismatches": stats.get("HeartbeatShadowMismatches"),
            "space_manager_shadow_mismatches": stats.get("SpaceManagerShadowMismatches"),
            "space_broadcast_queue_full": stats.get("SpaceBroadcastQueueFull"),
            "space_broadcast_failed": stats.get("SpaceBroadcastFailed"),
            "writer_pool_slow_writers": stats.get("WriterPoolSlowWriters"),
            "writer_pool_write_errors": stats.get("WriterPoolWriteErrors"),
            "writer_pool_write_close_errors": stats.get("WriterPoolWriteCloseErrors"),
            "writer_pool_write_timeouts": stats.get("WriterPoolWriteTimeouts"),
            "writer_pool_drain_timeouts": stats.get("WriterPoolDrainTimeouts"),
            "writer_pool_force_closed": stats.get("WriterPoolForceClosed"),
            "writer_pool_panics": stats.get("WriterPoolPanics"),
            "writer_pool_overflow_workers": stats.get("WriterPoolOverflowWorkers"),
            "writer_pool_pending_clients": stats.get("WriterPoolPendingClients"),
            "writer_pool_coalesced_wakes": stats.get("WriterPoolCoalescedWakes"),
            "writer_pool_writes": stats.get("WriterPoolWrites"),
            "writer_pool_write_p99_nanos": stats.get("WriterPoolWriteP99Nanos"),
            "writer_pool_wait_p99_nanos": stats.get("WriterPoolWaitP99Nanos"),
            "server_bcast_p99_ms": _us_to_ms(srv.get("server_bcast_p99_us")),
            "server_echo_errors": srv.get("server_echo_errors"),
            "broadcast_errors": srv.get("broadcast_errors"),
            "auth_errors": srv.get("auth_errors"),
            "goroutines_peak": res.get("goroutines_peak"),
            "goroutines_after": res.get("goroutines_after"),
            "rss_peak_kb": res.get("rss_peak_kb"),
            "fds_after": res.get("fds"),
        }
    return metrics


def _us_to_ms(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)):
        return float(value) / 1000.0
    return None


def _fmt_num(value: Any, digits: int = 2) -> str:
    if isinstance(value, (int, float)):
        return f"{value:.{digits}f}"
    return "n/a"


def _fmt_gib(value_kb: Any) -> str:
    if isinstance(value_kb, (int, float)) and value_kb > 0:
        return f"{value_kb / 1024.0 / 1024.0:.2f}"
    return "n/a"


def _load_json(path: Path) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not path.exists():
        return None, f"missing JSON report {path}"
    try:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, json.JSONDecodeError) as exc:
        return None, f"cannot read/parse {path}: {exc}"
    if not isinstance(data, dict):
        return None, f"unexpected JSON report shape in {path}"
    return data, None


def _start_process(
    cmd: List[str],
    cwd: Path,
    stdout_path: Path,
    stderr_path: Path,
) -> subprocess.Popen:
    out_f = stdout_path.open("wb")
    err_f = stderr_path.open("wb")
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            stdout=out_f,
            stderr=err_f,
        )
    finally:
        out_f.close()
        err_f.close()
    return proc


def _wait_ready(
    stdout_path: Path,
    marker: str,
    proc: subprocess.Popen,
    timeout: float,
) -> Tuple[bool, str]:
    deadline = time.monotonic() + timeout
    while True:
        if stdout_path.exists():
            try:
                text = stdout_path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                text = ""
            if marker in text:
                return True, ""
        rc = proc.poll()
        if rc is not None:
            return False, f"server exited before ready marker {marker!r} (rc={rc})"
        if time.monotonic() >= deadline:
            return False, f"timeout ({timeout}s) waiting for {marker!r}"
        time.sleep(0.05)


def _wait_process(proc: subprocess.Popen, timeout: float) -> Optional[int]:
    try:
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        return None


def _terminate_process(proc: Optional[subprocess.Popen]) -> None:
    if proc is None:
        return
    if proc.poll() is not None:
        return
    try:
        proc.kill()
        proc.wait(timeout=10)
    except Exception:
        pass


def _stop_server(proc: subprocess.Popen, timeout: float) -> Tuple[Optional[int], str]:
    if proc.poll() is not None:
        return proc.returncode, ""
    try:
        proc.send_signal(signal.SIGINT)
    except ProcessLookupError:
        return proc.wait(timeout=1), ""
    rc = _wait_process(proc, timeout)
    if rc is None:
        _terminate_process(proc)
        return None, f"server did not exit within {timeout}s after SIGINT; killed"
    return rc, ""


def run_case(
    case: Dict[str, Any],
    args: argparse.Namespace,
    repo_root: Path,
    output_dir: Path,
    binary: str,
) -> Dict[str, Any]:
    case_dir = output_dir / case["id"]
    case_dir.mkdir(parents=True, exist_ok=True)
    paths = {
        "dir": str(case_dir),
        "server_json": str(case_dir / "server.json"),
        "server_txt": str(case_dir / "server.txt"),
        "server_stderr": str(case_dir / "server.stderr.log"),
        "driver_json": str(case_dir / "driver.json"),
        "driver_txt": str(case_dir / "driver.txt"),
        "driver_stderr": str(case_dir / "driver.stderr.log"),
    }
    server_cmd = build_server_command(binary, args, case, Path(paths["server_json"]))
    driver_cmd = build_driver_command(binary, args, case, Path(paths["driver_json"]))

    extra_errors: List[str] = []
    server_proc: Optional[subprocess.Popen] = None
    driver_proc: Optional[subprocess.Popen] = None
    driver_rc: Optional[int] = None
    server_rc: Optional[int] = None
    started = time.time()

    try:
        try:
            server_proc = _start_process(
                server_cmd,
                repo_root,
                Path(paths["server_txt"]),
                Path(paths["server_stderr"]),
            )
        except OSError as exc:
            extra_errors.append(f"failed to start server process: {exc}")
        if server_proc is not None:
            ready, msg = _wait_ready(
                Path(paths["server_txt"]),
                "SERVER_CONFIG",
                server_proc,
                args.server_ready_timeout,
            )
            if not ready:
                extra_errors.append(f"server not ready: {msg}")
            else:
                try:
                    driver_proc = _start_process(
                        driver_cmd,
                        repo_root,
                        Path(paths["driver_txt"]),
                        Path(paths["driver_stderr"]),
                    )
                except OSError as exc:
                    extra_errors.append(f"failed to start driver process: {exc}")
                if driver_proc is not None:
                    driver_rc = _wait_process(driver_proc, args.driver_timeout)
                    if driver_rc is None:
                        extra_errors.append(
                            f"driver timed out after {args.driver_timeout}s; killed"
                        )
                        _terminate_process(driver_proc)
                        driver_rc = driver_proc.returncode
                    if args.post_driver_grace > 0:
                        time.sleep(args.post_driver_grace)
                if args.server_stop_mode == "signal":
                    server_rc, msg = _stop_server(server_proc, args.server_stop_timeout)
                    if server_rc is None:
                        extra_errors.append(msg)
                else:
                    server_rc = _wait_process(server_proc, args.server_stop_timeout)
                    if server_rc is None:
                        extra_errors.append(
                            f"server did not exit within {args.server_stop_timeout}s "
                            f"in duration stop mode; killed"
                        )
                        _terminate_process(server_proc)
                        server_rc = server_proc.returncode
    finally:
        _terminate_process(driver_proc)
        if server_proc is not None and server_proc.poll() is None:
            if args.server_stop_mode == "signal":
                rc2, _ = _stop_server(server_proc, args.server_stop_timeout)
                if server_rc is None:
                    server_rc = rc2
            _terminate_process(server_proc)
        if server_proc is not None and server_rc is None:
            server_rc = server_proc.returncode

    driver_report, driver_err = _load_json(Path(paths["driver_json"]))
    server_report, server_err = _load_json(Path(paths["server_json"]))
    for err in (driver_err, server_err):
        if err:
            extra_errors.append(err)

    errors = validate_reports(
        case,
        driver_report,
        driver_rc,
        server_report,
        server_rc,
        args,
        extra_errors=extra_errors,
    )
    metrics = extract_metrics(case, driver_report, server_report)
    result = {
        "id": case["id"],
        "write_model": case.get("write_model", "pool"),
        "ratio_pct": case["ratio_pct"],
        "ratio": case["ratio"],
        "workers": case["workers"],
        "slow_mode": case["slow_mode"],
        "port": case["port"],
        "status": "PASS" if not errors else "FAIL",
        "driver_rc": driver_rc,
        "server_rc": server_rc,
        "duration_sec": round(time.time() - started, 2),
        "paths": paths,
        "server_command": [shlex.join(server_cmd)],
        "driver_command": [shlex.join(driver_cmd)],
        "errors": errors,
        "metrics": metrics,
    }
    return result


def _comparison_entry(result: Dict[str, Any]) -> Dict[str, Any]:
    cl = (result.get("metrics") or {}).get("client") or {}
    sv = (result.get("metrics") or {}).get("server") or {}
    return {
        "id": result.get("id"),
        "status": result.get("status"),
        "errors": len(result.get("errors") or []),
        "fast_echo_complete_pct": cl.get("fast_echo_complete_pct"),
        "fast_bcast_complete_pct": cl.get("bcast_complete_pct"),
        "echo_p99_ms": cl.get("echo_p99_ms"),
        "bcast_p99_ms": cl.get("bcast_p99_ms"),
        "server_goroutines_peak": sv.get("goroutines_peak"),
        "server_rss_peak_kb": sv.get("rss_peak_kb"),
        "server_writer_write_errors": sv.get("writer_pool_write_errors"),
    }


def build_comparisons(results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_key: Dict[Tuple[int, int], Dict[str, Dict[str, Any]]] = {}
    for r in results:
        model = r.get("write_model") or (r.get("metrics") or {}).get("write_model")
        if model not in ("pool", "perconn"):
            continue
        key = (r["ratio_pct"], r["workers"])
        by_key.setdefault(key, {})[model] = r
    comparisons: List[Dict[str, Any]] = []
    for (ratio_pct, workers) in sorted(by_key):
        pair = by_key[(ratio_pct, workers)]
        if "perconn" in pair and "pool" in pair:
            comparisons.append(
                {
                    "ratio_pct": ratio_pct,
                    "workers": workers,
                    "perconn": _comparison_entry(pair["perconn"]),
                    "pool": _comparison_entry(pair["pool"]),
                }
            )
    return comparisons


def render_report(
    results: List[Dict[str, Any]],
    args: argparse.Namespace,
    generated_at: str,
    output_dir: Path,
    binary: str,
    build_cmd: Optional[str],
) -> str:
    lines: List[str] = []
    lines.append("# Writer-pool slow-consumer matrix run")
    lines.append("")
    lines.append(f"- generated_at: {generated_at}")
    lines.append(f"- output_dir: `{output_dir}`")
    lines.append(f"- loadtest binary: `{binary}`")
    if build_cmd:
        lines.append(f"- build command: `{build_cmd}`")
    lines.append(
        f"- profile={args.profile} config={args.config or '<profile default>'} "
        f"stages={args.stages or args.clients} hold={args.hold} "
        f"echo-payload={args.echo_payload_size} broadcast-payload={args.broadcast_payload_size} "
        f"slow-echo-payload={args.slow_echo_payload_size}"
    )
    lines.append(
        f"- write-model={getattr(args, 'write_model', 'pool')} "
        f"slow-consumer-mode={args.slow_consumer_mode} "
        f"slow-consumer-delay={args.slow_consumer_delay} "
        f"server-stop-mode={args.server_stop_mode} "
        f"server-duration={args.server_duration or '<signal>'}"
    )
    lines.append(
        f"- gates: min-completeness={args.min_completeness}% "
        f"callback-errors<={args.max_callback_errors} "
        f"server-echo-errors<={args.max_server_echo_errors} "
        f"write-errors<={args.max_write_errors} "
        f"write-close-errors<={args.max_write_close_errors} "
        f"write-timeouts<={args.max_write_timeouts} "
        f"drain-timeouts<={args.max_drain_timeouts} "
        f"force-closed<={args.max_force_closed} "
        f"goroutines-after<={args.max_goroutines_after} fds-after<={args.max_fds_after} "
        f"server-rss-peak<={args.max_server_rss_peak_kb}KB "
        f"driver-rss-peak<={args.max_driver_rss_peak_kb}KB "
        f"goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) "
        f"unless overridden"
    )
    lines.append("")
    header = (
        "| Case | write model | ratio | workers | status | fast echo % | fast bcast % | "
        "echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | "
        "srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | "
        "queue full/failed | clients after | errors |"
    )
    sep = "|" + "---|" * 18
    lines.append(header)
    lines.append(sep)
    for r in results:
        cl = r["metrics"].get("client") or {}
        sv = r["metrics"].get("server") or {}
        errors = r["errors"]
        err_text = "0" if not errors else f"{len(errors)} (see summary.json)"
        lines.append(
            "| {id} | {model} | {ratio}% | {workers} | {status} | {fast_echo} | {fast_bcast} | "
            "{echo_p99} | {bcast_p99} | {srv_gor}/{srv_gor_after} | {drv_gor} | "
            "{srv_rss} | {drv_rss} | {we}/{wce}/{wto} | {dto}/{fc} | {qf}/{bf} | "
            "{clients_after} | {err} |".format(
                id=r["id"],
                model=r.get("write_model", "pool"),
                ratio=r["ratio_pct"],
                workers=r["workers"],
                status=r["status"],
                fast_echo=_fmt_num(cl.get("fast_echo_complete_pct"), 2),
                fast_bcast=_fmt_num(cl.get("bcast_complete_pct"), 2),
                echo_p99=_fmt_num(cl.get("echo_p99_ms"), 1),
                bcast_p99=_fmt_num(cl.get("bcast_p99_ms"), 1),
                srv_gor=cl_num(sv.get("goroutines_peak")),
                srv_gor_after=cl_num(sv.get("goroutines_after")),
                drv_gor=cl_num(cl.get("goroutines_peak")),
                srv_rss=_fmt_gib(sv.get("rss_peak_kb")),
                drv_rss=_fmt_gib(cl.get("rss_peak_kb")),
                we=cl_num(sv.get("writer_pool_write_errors")),
                wce=cl_num(sv.get("writer_pool_write_close_errors")),
                wto=cl_num(sv.get("writer_pool_write_timeouts")),
                dto=cl_num(sv.get("writer_pool_drain_timeouts")),
                fc=cl_num(sv.get("writer_pool_force_closed")),
                qf=cl_num(sv.get("space_broadcast_queue_full")),
                bf=cl_num(sv.get("space_broadcast_failed")),
                clients_after=cl_num(sv.get("clients_after")),
                err=err_text,
            )
        )
    comparisons = build_comparisons(results)
    if comparisons:
        lines.append("")
        lines.append("## Default (perconn) vs pool comparison")
        lines.append("")
        lines.append(
            "| ratio | workers | perconn status | pool status | "
            "perconn fast echo % | pool fast echo % | "
            "perconn echo p99 ms | pool echo p99 ms | "
            "perconn srv gor peak | pool srv gor peak |"
        )
        lines.append("|" + "---|" * 10)
        for cmp in comparisons:
            pc = cmp["perconn"]
            pl = cmp["pool"]
            lines.append(
                "| {ratio}% | {workers} | {pcs} | {pls} | {pce} | {ple} | "
                "{pcp} | {plp} | {pcg} | {plg} |".format(
                    ratio=cmp["ratio_pct"],
                    workers=cmp["workers"],
                    pcs=pc.get("status"),
                    pls=pl.get("status"),
                    pce=_fmt_num(pc.get("fast_echo_complete_pct"), 2),
                    ple=_fmt_num(pl.get("fast_echo_complete_pct"), 2),
                    pcp=_fmt_num(pc.get("echo_p99_ms"), 1),
                    plp=_fmt_num(pl.get("echo_p99_ms"), 1),
                    pcg=cl_num(pc.get("server_goroutines_peak")),
                    plg=cl_num(pl.get("server_goroutines_peak")),
                )
            )
    lines.append("")
    passed = sum(1 for r in results if r["status"] == "PASS")
    lines.append(f"Summary: {passed}/{len(results)} cases passed.")
    failed = [r for r in results if r["status"] != "PASS"]
    if failed:
        lines.append("")
        lines.append("Failures:")
        for r in failed:
            lines.append(f"- `{r['id']}`: " + "; ".join(r["errors"][:5]))
            if len(r["errors"]) > 5:
                lines.append(f"  - ... {len(r['errors']) - 5} more errors in summary.json")
    return "\n".join(lines) + "\n"


def cl_num(value: Any) -> str:
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, (int, float)):
        return str(int(value)) if float(value).is_integer() else str(value)
    return "n/a"


def make_synthetic_driver(case: Dict[str, Any], target: int = 100) -> Dict[str, Any]:
    slow_clients = 0
    fast_clients = target
    if case["ratio_pct"] > 0:
        slow_clients = max(1, int(math.ceil(target * case["ratio"])))
        fast_clients = target - slow_clients
    stage: Dict[str, Any] = {
        "role": "client",
        "profile": "performance",
        "target": target,
        "connected": target,
        "ramp_errors": 0,
        "auth_ok": target,
        "auth_errors": 0,
        "ramp_ms": 100,
        "auth_ms": 100,
        "hold_ms": 1000,
        "status": "pass",
        "echo_sent": 200,
        "echo_recv": 200,
        "echo_complete_pct": 100.0,
        "echo_errs": 0,
        "parse_errs": 0,
        "echo_p50_us": 1000,
        "echo_p95_us": 2000,
        "echo_p99_us": 3000,
        "bcast_p50_us": 1000,
        "bcast_p95_us": 2000,
        "bcast_p99_us": 3000,
        "bcast_attempts": 0,
        "bcast_submitted": 0,
        "bcast_errors": 0,
        "bcast_recv": 500,
        "bcast_expected": 500,
        "bcast_complete_pct": 100.0,
        "resources": {
            "goroutines_peak": 600,
            "goroutines_after": 5,
            "rss_peak_kb": 100000,
            "rss_kb": 50000,
            "fds": 7,
        },
    }
    if case["ratio_pct"] > 0:
        stage["cohorts"] = {
            "mode": case["slow_mode"],
            "ratio": case["ratio"],
            "fast": {
                "clients": fast_clients,
                "echo_sent": 200,
                "echo_recv": 200,
                "send_errors": 0,
                "bcast_recv": 500,
                "recv_bytes": 1000,
            },
            "slow": {
                "clients": slow_clients,
                "echo_sent": 10,
                "echo_recv": 0,
                "send_errors": 0,
                "bcast_recv": 0,
                "recv_bytes": 0,
            },
        }
    return {
        "mode": "ramp",
        "role": "client",
        "profile": "performance",
        "config": "example/config.performance.json",
        "addr": f"127.0.0.1:{case['port']}",
        "auth_mode": "ws",
        "stages": [stage],
        "final": {
            "role": "client",
            "profile": "performance",
            "clients_total": target,
            "connect_errors": 0,
            "auth_send_errors": 0,
            "callback_errors": 0,
            "close_ms": 10,
            "stop_ms": 0,
            "stop_err": "<nil>",
            "goroutines_base": 5,
            "goroutines_after": 5,
            "heap_after_kb": 1000,
            "rss_kb": 50000,
            "fds": 7,
            "stop_reason": "",
            "server_clients": 0,
            "server_spaces": 0,
        },
    }


def make_synthetic_server(case: Dict[str, Any], stop_reason: str = "signal") -> Dict[str, Any]:
    write_model = case.get("write_model", "pool")
    return {
        "mode": "load",
        "role": "server",
        "profile": "performance",
        "config": "example/config.performance.json",
        "addr": f"127.0.0.1:{case['port']}",
        "auth_mode": "ws",
        "server": {
            "role": "server",
            "profile": "performance",
            "config": "example/config.performance.json",
            "addr": f"127.0.0.1:{case['port']}",
            "auth_mode": "ws",
            "write_model": write_model,
            "write_pool_workers": case["workers"] if write_model == "pool" else 0,
            "broadcast_interval": "1s",
            "stats_interval": "2s",
            "duration_ms": 5000,
            "stop_reason": stop_reason,
            "auth_ok": 100,
            "auth_errors": 0,
            "server_echo_errors": 0,
            "callback_errors": 0,
            "broadcast_attempts": 5,
            "broadcast_submitted": 5,
            "broadcast_errors": 0,
            "broadcast_expected": 500,
            "server_bcast_calls": 5,
            "server_bcast_p99_us": 3000,
            "server_writer_write_errors": 0,
            "server_writer_write_close_errors": 0,
            "server_writer_write_timeouts": 0,
            "server_writer_overflow_workers": 0,
            "server_writer_pending_clients": 0,
            "stop_ms": 0,
            "stop_err": "<nil>",
            "resources": {
                "goroutines_before": 5,
                "goroutines_peak": 150,
                "goroutines_after": 5,
                "heap_peak_kb": 1000,
                "heap_after_kb": 1000,
                "rss_kb": 20000,
                "rss_peak_kb": 20000,
                "fds": 7,
                "cpu_cores": 0.1,
            },
            "server_stats": {
                "Clients": 0,
                "Spaces": 0,
                "GlobalQueuedBytes": 0,
                "StopRemainingClients": 0,
                "BudgetAnomalies": 0,
                "ForceSettledEntries": 0,
                "HeartbeatShadowMismatches": 0,
                "StopNotifyMode": "async",
                "StopNotifyWorkers": 8,
                "StopNotifyDropped": 0,
                "SpaceBroadcastQueueFull": 0,
                "SpaceBroadcastFailed": 0,
                "SpaceManagerShadowMismatches": 0,
                "WriterPoolMode": "pool" if write_model == "pool" else "",
                "WriterPoolWorkers": case["workers"],
                "WriterPoolWriteErrors": 0,
                "WriterPoolWriteCloseErrors": 0,
                "WriterPoolWriteTimeouts": 0,
                "WriterPoolDrainTimeouts": 0,
                "WriterPoolForceClosed": 0,
                "WriterPoolPanics": 0,
                "WriterPoolSlowWriters": 0,
                "WriterPoolOverflowWorkers": 0,
                "WriterPoolPendingClients": 0,
                "WriterPoolCoalescedWakes": 0,
                "WriterPoolWrites": 1000,
            },
            "snapshots": [],
        },
    }


def run_self_test(args: argparse.Namespace) -> None:
    print("SELF-TEST: validating matrix generator, command builder and gates")
    # 1) Default matrix has exactly 16 unique ratio x worker cases.
    test_args = argparse.Namespace(**vars(args))
    test_args.write_model = "pool"
    test_args.ratios = DEFAULT_RATIOS
    test_args.workers = DEFAULT_WORKERS
    test_args.stages = ""
    test_args.clients = 10000
    test_args.base_port = 18180
    test_args.port_stride = 1
    cases = build_cases(test_args)
    assert len(cases) == 16, f"expected 16 cases, got {len(cases)}"
    pairs = {(c["ratio_pct"], c["workers"]) for c in cases}
    expected_pairs = {
        (r, w) for r in (0, 1, 5, 10) for w in (1, 4, 8, 16)
    }
    assert pairs == expected_pairs, f"unexpected matrix pairs: {pairs}"
    assert len({c["port"] for c in cases}) == 16, "case ports are not unique"
    assert all(len(c["stages"]) == 1 and c["stages"][0] == 10000 for c in cases)

    # 2) Command builder uses only existing loadtest flags and correct slow flags.
    out_dir = Path("/tmp/wsx-slow-matrix-selftest")
    for case in cases:
        srv_cmd = build_server_command(
            "loadtest-bin",
            test_args,
            case,
            out_dir / case["id"] / "server.json",
        )
        drv_cmd = build_driver_command(
            "loadtest-bin",
            test_args,
            case,
            out_dir / case["id"] / "driver.json",
        )
        joined = " ".join(srv_cmd + drv_cmd)
        assert srv_cmd[srv_cmd.index("-role") + 1] == "server"
        assert case["write_model"] == "pool"
        assert srv_cmd[srv_cmd.index("-write-model") + 1] == "pool"
        assert srv_cmd[srv_cmd.index("-write-workers") + 1] == str(case["workers"])
        assert drv_cmd[drv_cmd.index("-role") + 1] == "client"
        assert drv_cmd[drv_cmd.index("-mode") + 1] == "ramp"
        assert (
            drv_cmd[drv_cmd.index("-slow-consumer-mode") + 1]
            == ("none" if case["ratio_pct"] == 0 else test_args.slow_consumer_mode)
        )
        for forbidden in ("-tls", "-mtls", "-sni", "-tls-cert", "-tls-key"):
            assert forbidden not in joined, f"unexpected new flag {forbidden} in plan"
    # 2b) perconn and both tracks: distinguishable ids, commands and aligned pairing.
    perconn_args = argparse.Namespace(**vars(test_args))
    perconn_args.write_model = "perconn"
    pc_cases = build_cases(perconn_args)
    assert len(pc_cases) == 16, f"expected 16 perconn cases, got {len(pc_cases)}"
    assert len({c["id"] for c in pc_cases}) == 16
    assert all(c["id"].startswith("perconn-") for c in pc_cases)
    assert all(c["write_model"] == "perconn" for c in pc_cases)
    assert len({c["port"] for c in pc_cases}) == 16
    for case in pc_cases:
        srv_cmd = build_server_command(
            "loadtest-bin", perconn_args, case, out_dir / case["id"] / "server.json"
        )
        assert srv_cmd[srv_cmd.index("-write-model") + 1] == "perconn"
        assert "-write-workers" not in srv_cmd, "perconn track must not pass -write-workers"
        assert case["id"] not in {c["id"] for c in cases}

    both_args = argparse.Namespace(**vars(test_args))
    both_args.write_model = "both"
    both_cases = build_cases(both_args)
    assert len(both_cases) == 32, f"expected 32 both-track cases, got {len(both_cases)}"
    assert len({c["id"] for c in both_cases}) == 32, "both-track case ids are not unique"
    assert len({c["port"] for c in both_cases}) == 32, "both-track case ports are not unique"
    assert sum(1 for c in both_cases if c["write_model"] == "pool") == 16
    assert sum(1 for c in both_cases if c["write_model"] == "perconn") == 16
    assert {c["id"] for c in cases}.issubset({c["id"] for c in both_cases})
    print("SELF-TEST: matrix generation and command builder OK")

    # 3) Validation accepts synthetic valid reports (slow case and ratio=0 case).
    base_case = {
        "index": 0,
        "id": "selftest-r05-w4",
        "write_model": "pool",
        "ratio_pct": 5,
        "ratio": 0.05,
        "workers": 4,
        "port": 18180,
        "stages": [100],
        "slow_mode": "stall",
        "dir": None,
    }
    test_args.server_stop_mode = "signal"
    test_args.slow_consumer_mode = "stall"
    test_args.slow_echo_payload_size = 0
    driver = make_synthetic_driver(base_case, 100)
    server = make_synthetic_server(base_case, "signal")
    errors = validate_reports(base_case, driver, 0, server, 0, test_args)
    assert not errors, f"synthetic valid report failed: {errors}"

    zero_case = dict(base_case)
    zero_case.update(
        {
            "id": "selftest-r00-w4",
            "ratio_pct": 0,
            "ratio": 0.0,
            "slow_mode": "none",
        }
    )
    errors = validate_reports(
        zero_case,
        make_synthetic_driver(zero_case, 100),
        0,
        make_synthetic_server(zero_case, "signal"),
        0,
        test_args,
    )
    assert not errors, f"synthetic ratio=0 report failed: {errors}"

    perconn_case = dict(base_case)
    perconn_case.update({"id": "selftest-perconn-r05-w4", "write_model": "perconn"})
    errors = validate_reports(
        perconn_case,
        make_synthetic_driver(perconn_case, 100),
        0,
        make_synthetic_server(perconn_case, "signal"),
        0,
        test_args,
    )
    assert not errors, f"synthetic perconn report failed: {errors}"

    bad_model = copy.deepcopy(make_synthetic_server(perconn_case, "signal"))
    bad_model["server"]["write_model"] = "pool"
    errors = validate_reports(
        perconn_case,
        make_synthetic_driver(perconn_case, 100),
        0,
        bad_model,
        0,
        test_args,
    )
    assert any("write_model" in e for e in errors), f"perconn write_model mismatch not caught: {errors}"

    # Two-track comparison summary pairs perconn and pool by ratio/workers.
    comp_results = [
        {
            "id": "r05-w4",
            "write_model": "pool",
            "ratio_pct": 5,
            "workers": 4,
            "status": "PASS",
            "errors": [],
            "metrics": {"client": {}, "server": {}},
        },
        {
            "id": "perconn-r05-w4",
            "write_model": "perconn",
            "ratio_pct": 5,
            "workers": 4,
            "status": "PASS",
            "errors": [],
            "metrics": {"client": {}, "server": {}},
        },
    ]
    comps = build_comparisons(comp_results)
    assert len(comps) == 1 and comps[0]["perconn"]["id"] == "perconn-r05-w4"
    assert comps[0]["pool"]["id"] == "r05-w4"
    assert build_comparisons(comp_results[:1]) == []

    def expect_fail(mutator, needle: str) -> None:
        d = copy.deepcopy(driver)
        s = copy.deepcopy(server)
        d_rc = 0
        s_rc = 0
        d_rc, s_rc = mutator(d, s, d_rc, s_rc)
        errs = validate_reports(base_case, d, d_rc, s, s_rc, test_args)
        assert errs, f"expected failure containing {needle!r}, got no errors"
        joined_errors = " | ".join(errs)
        assert needle in joined_errors, f"expected {needle!r} in errors, got: {joined_errors}"

    def mutate_fast(d, s, dr, sr):
        d["stages"][0]["cohorts"]["fast"]["echo_recv"] = 0
        return dr, sr
    expect_fail(mutate_fast, "fast cohort echo completeness")

    def mutate_queue_full(d, s, dr, sr):
        s["server"]["server_stats"]["SpaceBroadcastQueueFull"] = 1
        return dr, sr
    expect_fail(mutate_queue_full, "queue full")

    def mutate_write_err(d, s, dr, sr):
        s["server"]["server_stats"]["WriterPoolWriteErrors"] = 2
        return dr, sr
    expect_fail(mutate_write_err, "writer pool write errors")

    def mutate_force_closed(d, s, dr, sr):
        s["server"]["server_stats"]["WriterPoolForceClosed"] = 1
        return dr, sr
    expect_fail(mutate_force_closed, "force closed")

    def mutate_goroutines(d, s, dr, sr):
        s["server"]["resources"]["goroutines_peak"] = 10**9
        return dr, sr
    expect_fail(mutate_goroutines, "goroutine peak")

    def mutate_rss(d, s, dr, sr):
        d["stages"][0]["resources"]["rss_peak_kb"] = 10**12
        return dr, sr
    expect_fail(mutate_rss, "RSS peak")

    def mutate_cleanup(d, s, dr, sr):
        s["server"]["server_stats"]["Clients"] = 3
        return dr, sr
    expect_fail(mutate_cleanup, "server clients after stop")

    def mutate_driver_rc(d, s, dr, sr):
        return 1, sr
    expect_fail(mutate_driver_rc, "driver exit code")

    def mutate_bcast(d, s, dr, sr):
        d["stages"][0]["bcast_recv"] = 0
        return dr, sr
    expect_fail(mutate_bcast, "fast broadcast completeness")

    print("SELF-TEST: validation gates OK")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--loadtest-bin",
        default="",
        help="existing scripts/loadtest binary; default builds one under <output-dir>/bin/loadtest",
    )
    parser.add_argument(
        "--go-bin",
        default="go",
        help="go executable used to build scripts/loadtest (default: go)",
    )
    parser.add_argument(
        "--repo-root",
        default="",
        help="repository root used as subprocess cwd (default: script's repo root)",
    )
    parser.add_argument("--profile", default="performance", choices=("performance", "security"))
    parser.add_argument(
        "--config",
        default=DEFAULT_CONFIG,
        help="loadtest -config path (relative to repo root); empty uses profile default",
    )
    parser.add_argument(
        "--write-model",
        default="pool",
        choices=("pool", "perconn", "both"),
        help=(
            "server writer model track: pool (default, existing 16-case matrix), "
            "perconn (default/per-connection path), or both (32 aligned cases with "
            "perconn-vs-pool comparison)"
        ),
    )
    parser.add_argument("--clients", type=int, default=10000, help="default ramp target when --stages is empty")
    parser.add_argument(
        "--stages",
        default="",
        help="comma-separated ramp targets passed to -stages (default: --clients)",
    )
    parser.add_argument("--hold", default="5s", help="ramp -hold duration (Go duration string)")
    parser.add_argument("--send-interval", default="2s", help="driver -send-interval")
    parser.add_argument("--broadcast-interval", default="1s", help="server/client -broadcast-interval")
    parser.add_argument("--stats-interval", default="2s", help="server -stats-interval")
    parser.add_argument("--ramp-workers", type=int, default=16, help="driver -ramp-workers")
    parser.add_argument(
        "--source-ips",
        default="127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9,127.0.0.10,127.0.0.11,127.0.0.12",
        help="driver -source-ips (empty omits the flag; multiple IPs avoid ephemeral-port/TIME_WAIT exhaustion across the 16x10k matrix)",
    )
    parser.add_argument("--echo-payload-size", type=int, default=64, help="driver -echo-payload-size")
    parser.add_argument(
        "--broadcast-payload-size",
        type=int,
        default=64,
        help="driver -broadcast-payload-size",
    )
    parser.add_argument(
        "--slow-echo-payload-size",
        type=int,
        default=0,
        help="driver -slow-echo-payload-size (0 omits flag = reuse echo payload)",
    )
    parser.add_argument(
        "--slow-consumer-mode",
        default="stall",
        choices=("stall", "slow"),
        help="mode for ratio > 0 cases (ratio 0 always uses none)",
    )
    parser.add_argument(
        "--slow-consumer-delay",
        default="100ms",
        help="driver -slow-consumer-delay when --slow-consumer-mode=slow",
    )
    parser.add_argument(
        "--ratios",
        default=DEFAULT_RATIOS,
        help="comma-separated slow-consumer percentages (default: 0,1,5,10)",
    )
    parser.add_argument(
        "--workers",
        default=DEFAULT_WORKERS,
        help="comma-separated writer_pool workers values (default: 1,4,8,16)",
    )
    parser.add_argument("--base-port", type=int, default=18180, help="first loopback port")
    parser.add_argument("--port-stride", type=int, default=1, help="port increment between cases")
    parser.add_argument(
        "--output-dir",
        default=DEFAULT_OUTPUT_DIR,
        help="output root (relative paths are resolved against repo root)",
    )
    parser.add_argument(
        "--server-stop-mode",
        default="signal",
        choices=("signal", "duration"),
        help="signal: SIGINT after driver exits; duration: wait for -server-duration",
    )
    parser.add_argument(
        "--server-duration",
        default="",
        help="pass -server-duration <value> (required in duration stop mode; optional safety cap in signal mode)",
    )
    parser.add_argument("--server-ready-timeout", type=float, default=30.0, help="seconds to wait for SERVER_CONFIG")
    parser.add_argument("--driver-timeout", type=float, default=300.0, help="seconds to wait for driver exit")
    parser.add_argument(
        "--server-stop-timeout",
        type=float,
        default=30.0,
        help="seconds to wait for graceful server exit",
    )
    parser.add_argument(
        "--post-driver-grace",
        type=float,
        default=1.0,
        help="seconds to wait after driver exit before signaling server",
    )
    parser.add_argument(
        "--min-completeness",
        type=float,
        default=99.9,
        help="minimum fast cohort echo/broadcast completeness percentage (default: 99.9)",
    )
    parser.add_argument(
        "--max-server-goroutines-peak",
        type=int,
        default=0,
        help="max server goroutine peak (0 = auto 2*max_stage+2000)",
    )
    parser.add_argument(
        "--max-driver-goroutines-peak",
        type=int,
        default=0,
        help="max driver goroutine peak (0 = auto 6*max_stage+2000)",
    )
    parser.add_argument(
        "--max-server-rss-peak-kb",
        type=int,
        default=4 * 1024 * 1024,
        help="max server RSS peak in KB (default: 4GiB)",
    )
    parser.add_argument(
        "--max-driver-rss-peak-kb",
        type=int,
        default=4 * 1024 * 1024,
        help="max driver RSS peak in KB (default: 4GiB)",
    )
    parser.add_argument("--max-goroutines-after", type=int, default=64, help="max goroutines after cleanup")
    parser.add_argument("--max-fds-after", type=int, default=64, help="max FDs after cleanup")
    parser.add_argument("--max-write-errors", type=int, default=0, help="max WriterPoolWriteErrors")
    parser.add_argument(
        "--max-write-close-errors",
        type=int,
        default=0,
        help="max WriterPoolWriteCloseErrors",
    )
    parser.add_argument(
        "--max-write-timeouts",
        type=int,
        default=0,
        help="max WriterPoolWriteTimeouts",
    )
    parser.add_argument(
        "--max-drain-timeouts",
        type=int,
        default=0,
        help="max WriterPoolDrainTimeouts",
    )
    parser.add_argument(
        "--max-force-closed",
        type=int,
        default=0,
        help="max WriterPoolForceClosed",
    )
    parser.add_argument(
        "--max-server-echo-errors",
        type=int,
        default=0,
        help="max server_echo_errors (raise only for stress profiles)",
    )
    parser.add_argument(
        "--max-server-broadcast-errors",
        type=int,
        default=0,
        help="max server broadcast_errors",
    )
    parser.add_argument(
        "--max-callback-errors",
        type=int,
        default=0,
        help="max driver/server callback_errors",
    )
    parser.add_argument("--fail-fast", action="store_true", help="stop after first failed case")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print command plan and run self-tests; do not build or start processes",
    )
    parser.add_argument("--self-test", action="store_true", help="run built-in self-tests and exit")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.self_test:
        run_self_test(args)
        return 0

    if args.server_stop_mode == "duration" and not args.server_duration:
        parser.error("--server-duration is required when --server-stop-mode=duration")
    if args.clients <= 0:
        parser.error("--clients must be positive")
    if args.ramp_workers <= 0:
        parser.error("--ramp-workers must be positive")
    for name in (
        "server_ready_timeout",
        "driver_timeout",
        "server_stop_timeout",
        "post_driver_grace",
    ):
        if getattr(args, name) < 0:
            parser.error(f"--{name.replace('_', '-')} must be non-negative")
    if args.min_completeness <= 0 or args.min_completeness > 100:
        parser.error("--min-completeness must be in (0,100]")
    for name in (
        "max_server_rss_peak_kb",
        "max_driver_rss_peak_kb",
        "max_goroutines_after",
        "max_fds_after",
    ):
        if getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")

    repo_root = resolve_repo_root(args)
    output_dir = resolve_output_dir(args, repo_root)
    cases = build_cases(args)
    existing_bin = resolve_binary(args, repo_root)
    build_cmd: Optional[str] = None
    if existing_bin is None:
        binary_path = output_dir / "bin" / "loadtest"
        build_cmd = shlex.join([args.go_bin, "build", "-o", str(binary_path), "./scripts/loadtest"])
        binary = str(binary_path)
    else:
        binary = str(existing_bin)

    if args.dry_run:
        run_self_test(args)
        print("DRY-RUN: no processes started and no files written")
        print(f"repo_root: {repo_root}")
        print(f"output_dir: {output_dir}")
        if build_cmd:
            print(f"build (cwd={repo_root}): {build_cmd}")
        else:
            print(f"using existing binary: {binary}")
        if args.server_stop_mode == "signal":
            print(
                f"stop mode: signal (SIGINT after driver exit + {args.post_driver_grace}s grace; "
                f"graceful wait {args.server_stop_timeout}s)"
            )
        else:
            print(
                f"stop mode: duration (-server-duration {args.server_duration}; "
                f"post-driver wait {args.server_stop_timeout}s)"
            )
        for case in cases:
            case_dir = output_dir / case["id"]
            srv_json = case_dir / "server.json"
            drv_json = case_dir / "driver.json"
            srv_cmd = build_server_command(binary, args, case, srv_json)
            drv_cmd = build_driver_command(binary, args, case, drv_json)
            limits = gate_limits(args, case)
            print("")
            print(
                f"[{case['id']}] write_model={case['write_model']} "
                f"ratio={case['ratio_pct']}% workers={case['workers']} "
                f"port={case['port']} slow_mode={case['slow_mode']} "
                f"gor_limits=server:{limits['max_server_goroutines_peak']}/"
                f"driver:{limits['max_driver_goroutines_peak']}"
            )
            print(f"  dir: {case_dir}")
            print(f"  server: {shlex.join(srv_cmd)}")
            print(f"  server stdout -> {case_dir / 'server.txt'}")
            print(f"  driver: {shlex.join(drv_cmd)}")
            print(f"  driver stdout -> {case_dir / 'driver.txt'}")
        print("")
        print(f"DRY-RUN plan: {len(cases)} cases")
        return 0

    if existing_bin is not None and not existing_bin.exists():
        print(f"loadtest binary not found: {existing_bin}", file=sys.stderr)
        return 1

    if existing_bin is None:
        assert build_cmd is not None
        binary_path = Path(binary)
        binary_path.parent.mkdir(parents=True, exist_ok=True)
        print(f"building loadtest: {build_cmd}")
        build = subprocess.run(
            [args.go_bin, "build", "-o", str(binary_path), "./scripts/loadtest"],
            cwd=str(repo_root),
        )
        if build.returncode != 0:
            print(f"go build failed with exit code {build.returncode}", file=sys.stderr)
            return 1
        if not binary_path.exists():
            print(f"go build produced no binary at {binary_path}", file=sys.stderr)
            return 1

    output_dir.mkdir(parents=True, exist_ok=True)
    generated_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    results: List[Dict[str, Any]] = []
    failed_any = False
    for case in cases:
        print(
            f"=== case {case['id']} write_model={case['write_model']} "
            f"ratio={case['ratio_pct']}% workers={case['workers']} "
            f"port={case['port']} ===",
            flush=True,
        )
        try:
            result = run_case(case, args, repo_root, output_dir, binary)
        except KeyboardInterrupt:
            print("interrupted", file=sys.stderr)
            return 130
        results.append(result)
        print(
            f"{case['id']}: {result['status']} rc(driver/server)="
            f"{result['driver_rc']}/{result['server_rc']} "
            f"errors={len(result['errors'])}",
            flush=True,
        )
        for err in result["errors"]:
            print(f"ERROR [{case['id']}]: {err}", file=sys.stderr)
        if result["status"] != "PASS":
            failed_any = True
            if args.fail_fast:
                break

    report_text = render_report(
        results,
        args,
        generated_at,
        output_dir,
        binary,
        build_cmd,
    )
    report_path = output_dir / "report.md"
    summary_path = output_dir / "summary.json"
    report_path.write_text(report_text, encoding="utf-8")
    summary = {
        "generated_at": generated_at,
        "repo_root": str(repo_root),
        "output_dir": str(output_dir),
        "loadtest_bin": binary,
        "build_command": build_cmd,
        "params": {
            "profile": args.profile,
            "config": args.config,
            "write_model": args.write_model,
            "clients": args.clients,
            "stages": args.stages or str(args.clients),
            "hold": args.hold,
            "send_interval": args.send_interval,
            "broadcast_interval": args.broadcast_interval,
            "stats_interval": args.stats_interval,
            "ramp_workers": args.ramp_workers,
            "source_ips": args.source_ips,
            "echo_payload_size": args.echo_payload_size,
            "broadcast_payload_size": args.broadcast_payload_size,
            "slow_echo_payload_size": args.slow_echo_payload_size,
            "slow_consumer_mode": args.slow_consumer_mode,
            "slow_consumer_delay": args.slow_consumer_delay,
            "ratios": args.ratios,
            "workers": args.workers,
            "base_port": args.base_port,
            "port_stride": args.port_stride,
            "server_stop_mode": args.server_stop_mode,
            "server_duration": args.server_duration,
            "server_ready_timeout": args.server_ready_timeout,
            "driver_timeout": args.driver_timeout,
            "server_stop_timeout": args.server_stop_timeout,
            "post_driver_grace": args.post_driver_grace,
            "min_completeness": args.min_completeness,
            "max_server_goroutines_peak": args.max_server_goroutines_peak,
            "max_driver_goroutines_peak": args.max_driver_goroutines_peak,
            "max_server_rss_peak_kb": args.max_server_rss_peak_kb,
            "max_driver_rss_peak_kb": args.max_driver_rss_peak_kb,
            "max_goroutines_after": args.max_goroutines_after,
            "max_fds_after": args.max_fds_after,
            "max_write_errors": args.max_write_errors,
            "max_write_close_errors": args.max_write_close_errors,
            "max_write_timeouts": args.max_write_timeouts,
            "max_drain_timeouts": args.max_drain_timeouts,
            "max_force_closed": args.max_force_closed,
            "max_server_echo_errors": args.max_server_echo_errors,
            "max_server_broadcast_errors": args.max_server_broadcast_errors,
            "max_callback_errors": args.max_callback_errors,
        },
        "summary": {
            "total": len(results),
            "passed": sum(1 for r in results if r["status"] == "PASS"),
            "failed": sum(1 for r in results if r["status"] != "PASS"),
            "write_model": args.write_model,
        },
        "comparisons": build_comparisons(results),
        "cases": results,
    }
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print("")
    print(report_text, end="")
    print(f"wrote summary: {summary_path}")
    print(f"wrote report: {report_path}")
    if failed_any:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
