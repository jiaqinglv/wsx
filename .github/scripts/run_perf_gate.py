#!/usr/bin/env python3
"""PRF-1 periodic/self-hosted performance gate driver.

Runs the 10k/20k default-path (per-conn/legacy heartbeat/sync broadcast/single
shard) vs pool4 comparison with independent server/client `scripts/loadtest`
processes, invokes `.github/scripts/check_loadtest.py` for each driver ramp
report, invokes `.github/scripts/run_slow_consumer_matrix.py` for the slow
consumer matrix, validates required target hits and writes raw artifacts plus
hardware fingerprint, summary.json, metrics.csv and report.md.

Uses Python 3 standard library only. `--dry-run` prints the full command plan
without starting processes or writing files; `--self-test` runs pure built-in
checks of scenario/config/command/gate generation.
"""

from __future__ import annotations

import argparse
import atexit
import copy
import datetime
import json
import os
import platform
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


DEFAULT_TARGETS = "10000,20000"
DEFAULT_OUTPUT_DIR = "artifacts/performance/periodic"
DEFAULT_CONFIG = "example/config.json"
DEFAULT_RATIOS = "0,1,5,10"
DEFAULT_WORKERS = "1,4,8,16"
DEFAULT_SOURCE_IPS = "127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9,127.0.0.10,127.0.0.11,127.0.0.12"


def tls_enabled(args: argparse.Namespace) -> bool:
    return bool(getattr(args, "tls", False))


def tls_material_of(args: argparse.Namespace) -> Optional[Dict[str, Any]]:
    if not tls_enabled(args):
        return None
    material = getattr(args, "_tls_material", None)
    if not isinstance(material, dict):
        raise SystemExit("internal error: --tls enabled but TLS material was not resolved")
    return material


def build_self_signed_cert_command(
    openssl_bin: str, cert_path: Path, key_path: Path
) -> List[str]:
    return [
        openssl_bin,
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-keyout",
        str(key_path),
        "-out",
        str(cert_path),
        "-days",
        "2",
        "-subj",
        "/CN=localhost",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,digitalSignature,keyCertSign",
        "-addext",
        "extendedKeyUsage=serverAuth",
        "-addext",
        "subjectAltName=DNS:localhost,IP:127.0.0.1",
    ]


def tls_temp_base() -> Path:
    tmp = Path("/tmp")
    if tmp.is_dir() and os.access(str(tmp), os.W_OK):
        return tmp
    return Path(tempfile.gettempdir())


def resolve_tls_material(
    args: argparse.Namespace, repo_root: Path, generate: bool
) -> Optional[Dict[str, Any]]:
    if not tls_enabled(args):
        return None
    cert_arg = getattr(args, "tls_cert", "") or ""
    key_arg = getattr(args, "tls_key", "") or ""
    ca_arg = getattr(args, "tls_ca", "") or ""
    server_name = (getattr(args, "tls_server_name", "") or "").strip()
    if bool(cert_arg) != bool(key_arg):
        raise SystemExit("--tls-cert and --tls-key must be provided together")
    if ca_arg and not cert_arg:
        raise SystemExit("--tls-ca requires --tls-cert and --tls-key")
    if cert_arg:
        cert_path = resolve_path(cert_arg, repo_root)
        key_path = resolve_path(key_arg, repo_root)
        ca_path = resolve_path(ca_arg, repo_root) if ca_arg else cert_path
        for label, path in (("cert", cert_path), ("key", key_path), ("ca", ca_path)):
            if not path.is_file():
                raise SystemExit(f"--tls: {label} file not found: {path}")
        return {
            "cert": str(cert_path),
            "key": str(key_path),
            "ca": str(ca_path),
            "server_name": server_name,
            "temp_dir": None,
            "generated": False,
        }

    openssl_bin = shutil.which("openssl")
    if not openssl_bin:
        raise SystemExit(
            "--tls: openssl not found in PATH; install openssl or pass --tls-cert/--tls-key"
        )
    base = tls_temp_base()
    planned_dir = base / f"prf1-tls-{os.getpid()}"
    if not generate:
        return {
            "cert": str(planned_dir / "server.crt"),
            "key": str(planned_dir / "server.key"),
            "ca": str(planned_dir / "server.crt"),
            "server_name": server_name,
            "temp_dir": None,
            "generated": True,
            "planned_dir": str(planned_dir),
        }

    temp_dir = Path(tempfile.mkdtemp(prefix="prf1-tls-", dir=str(base)))
    cert_path = temp_dir / "server.crt"
    key_path = temp_dir / "server.key"
    cmd = build_self_signed_cert_command(openssl_bin, cert_path, key_path)
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError) as exc:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise SystemExit(f"--tls: failed to generate self-signed cert: {exc}") from exc
    if proc.returncode != 0 or not cert_path.is_file() or not key_path.is_file():
        shutil.rmtree(temp_dir, ignore_errors=True)
        detail = (proc.stderr or proc.stdout or "").strip()
        raise SystemExit(
            f"--tls: openssl failed to generate self-signed cert "
            f"(rc={proc.returncode}): {detail}"
        )
    try:
        os.chmod(key_path, 0o600)
    except OSError:
        pass
    return {
        "cert": str(cert_path),
        "key": str(key_path),
        "ca": str(cert_path),
        "server_name": server_name,
        "temp_dir": str(temp_dir),
        "generated": True,
    }


def cleanup_tls_material(material: Optional[Dict[str, Any]]) -> None:
    if not isinstance(material, dict):
        return
    temp_dir = material.get("temp_dir")
    if temp_dir:
        shutil.rmtree(str(temp_dir), ignore_errors=True)
        material["temp_dir"] = None


def parse_targets(raw: str) -> List[int]:
    targets: List[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            value = int(token)
        except ValueError as exc:
            raise SystemExit(f"--targets: invalid integer {token!r} in {raw!r}") from exc
        if value <= 0:
            raise SystemExit(f"--targets: values must be positive, got {value}")
        if value in targets:
            raise SystemExit(f"--targets: duplicate value {value}")
        targets.append(value)
    if not targets:
        raise SystemExit("--targets: must not be empty")
    return targets


def repo_root_of(args: argparse.Namespace) -> Path:
    if getattr(args, "repo_root", ""):
        return Path(args.repo_root).resolve()
    return Path(__file__).resolve().parents[2]


def resolve_path(value: str, repo_root: Path) -> Path:
    p = Path(value)
    if not p.is_absolute():
        p = repo_root / p
    return p.resolve()


def build_scenarios(
    targets: List[int], base_port: int, include_pool: bool = True
) -> List[Dict[str, Any]]:
    scenarios: List[Dict[str, Any]] = []
    idx = 0
    modes = [("default", "perconn", 0)]
    if include_pool:
        modes.append(("pool4", "pool", 4))
    for target in targets:
        for mode, write_model, workers in modes:
            scenarios.append(
                {
                    "id": f"{mode}-{target}",
                    "target": target,
                    "mode": mode,
                    "write_model": write_model,
                    "write_workers": workers,
                    "port": base_port + idx * 2,
                    "dir": None,
                }
            )
            idx += 1
    return scenarios


def generate_runtime_configs(
    base_cfg: Dict[str, Any], max_target: int
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Derive default-path and pool4 configs from example/config.json.

    All default-path semantics (writer_pool_enabled=false, heartbeat_scan_mode=
    legacy, space_broadcast_async_enabled=false, server_clients_shards=1) are
    pinned explicitly. Capacity edits:
    - max_connections raised to at least 2 * max_target because example/config.json
      defaults to 1000, which is the nightly 1k smoke ceiling and cannot accept
      10k/20k clients;
    - max_concurrent_on_connect raised to at least 1024 (matching
      example/config.performance.json) because example/config.json leaves it at
      the server default 64 and OnAuth/OnConnect slot acquisition is non-blocking:
      a 10k burst can transiently exceed 64 concurrent auth callbacks and reject
      valid clients ("auth callback concurrency limit reached"), surfacing as
      connect_or_auth/callback_errors in the gate.
    """
    cap = max(int(base_cfg.get("max_connections", 0) or 0), max_target * 2)
    auth_concurrency = max(
        int(base_cfg.get("max_concurrent_on_connect", 0) or 0), 1024
    )
    default_cfg = copy.deepcopy(base_cfg)
    default_cfg.update(
        {
            "max_connections": cap,
            "max_concurrent_on_connect": auth_concurrency,
            "writer_pool_enabled": False,
            "heartbeat_scan_mode": "legacy",
            "space_broadcast_async_enabled": False,
            "server_clients_shards": 1,
        }
    )
    pool_cfg = copy.deepcopy(default_cfg)
    pool_cfg.update(
        {
            "writer_pool_enabled": True,
            "writer_pool_workers": 4,
        }
    )
    return default_cfg, pool_cfg


def scenario_limits(scenario: Dict[str, Any], args: argparse.Namespace) -> Dict[str, int]:
    target = scenario["target"]
    server_gor = getattr(args, "max_server_goroutines_peak", 0)
    if server_gor <= 0:
        # Steady state for the default per-connection server is ~2 goroutines per
        # client, but the ramp can briefly overlap handshake/upgrade goroutines
        # with the long-lived read/write pair (observed ~2.35x target on 50k
        # local loopback). Keep the handshake transient headroom while the
        # post-stop `goroutines_after` limit still catches real leaks.
        server_gor = 3 * target + 2000
    driver_gor = getattr(args, "max_driver_goroutines_peak", 0)
    if driver_gor <= 0:
        driver_gor = 6 * target + 2000
    driver_stop = max(150000, driver_gor + 2000)
    max_rss = args.max_rss_peak_kb
    if max_rss <= 0:
        max_rss = 4194304
    return {
        "max_server_goroutines_peak": server_gor,
        "max_driver_goroutines_peak": driver_gor,
        "max_driver_goroutines_stop": driver_stop,
        "max_rss_peak_kb": max_rss,
        "max_goroutines_after": args.max_goroutines_after,
        "max_fds_after": args.max_fds_after,
        "min_completeness": args.min_completeness,
    }


def build_server_command(
    binary: str,
    args: argparse.Namespace,
    scenario: Dict[str, Any],
    config_path: Path,
    server_json: Path,
) -> List[str]:
    cmd = [
        binary,
        "-role",
        "server",
        "-profile",
        "performance",
        "-config",
        str(config_path),
        "-listen",
        f"127.0.0.1:{scenario['port']}",
        "-stats-interval",
        args.stats_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-write-model",
        scenario["write_model"],
    ]
    if scenario["write_workers"] > 0:
        cmd += ["-write-workers", str(scenario["write_workers"])]
    tls_material = tls_material_of(args)
    if tls_material is not None:
        cmd += ["-cert", tls_material["cert"], "-key", tls_material["key"]]
    cmd += ["-out", str(server_json)]
    return cmd


def build_driver_command(
    binary: str,
    args: argparse.Namespace,
    scenario: Dict[str, Any],
    config_path: Path,
    driver_json: Path,
) -> List[str]:
    tls_material = tls_material_of(args)
    scheme = "wss" if tls_material is not None else "ws"
    cmd = [
        binary,
        "-role",
        "client",
        "-profile",
        "performance",
        "-config",
        str(config_path),
        "-server-url",
        f"{scheme}://127.0.0.1:{scenario['port']}/",
        "-mode",
        "ramp",
        "-stages",
        str(scenario["target"]),
        "-hold",
        args.hold,
        "-send-interval",
        args.send_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-ramp-workers",
        str(args.ramp_workers),
        "-max-goroutines",
        str(scenario_limits(scenario, args)["max_driver_goroutines_stop"]),
        "-write-model",
        scenario["write_model"],
    ]
    if scenario["write_workers"] > 0:
        cmd += ["-write-workers", str(scenario["write_workers"])]
    if args.source_ips:
        cmd += ["-source-ips", args.source_ips]
    if tls_material is not None:
        cmd += ["-client-ca", tls_material["ca"]]
        if tls_material.get("server_name"):
            cmd += ["-server-name", tls_material["server_name"]]
    cmd += ["-out", str(driver_json)]
    return cmd


def build_check_command(
    args: argparse.Namespace,
    scenario: Dict[str, Any],
    driver_json: Path,
    driver_rc: int,
) -> List[str]:
    limits = scenario_limits(scenario, args)
    return [
        sys.executable,
        str(resolve_path(args.check_script, repo_root_of(args))),
        "--kind",
        "ramp",
        "--report",
        str(driver_json),
        "--rc",
        str(driver_rc),
        "--label",
        scenario["id"],
        "--role",
        "client",
        "--expected-stages",
        str(scenario["target"]),
        "--min-completeness",
        str(limits["min_completeness"]),
        "--max-goroutines-peak",
        str(limits["max_driver_goroutines_peak"]),
        "--max-rss-peak-kb",
        str(limits["max_rss_peak_kb"]),
        "--max-goroutines-after-slack",
        "64",
        "--max-fds-after",
        str(args.max_fds_after),
    ]


def build_slow_matrix_command(
    args: argparse.Namespace,
    repo_root: Path,
    binary: str,
    output_dir: Path,
) -> List[str]:
    return [
        sys.executable,
        str(resolve_path(args.slow_matrix_script, repo_root)),
        "--loadtest-bin",
        binary,
        "--profile",
        "performance",
        "--clients",
        str(args.slow_matrix_stage),
        "--stages",
        str(args.slow_matrix_stage),
        "--hold",
        args.hold,
        "--send-interval",
        args.send_interval,
        "--broadcast-interval",
        args.broadcast_interval,
        "--stats-interval",
        args.stats_interval,
        "--ramp-workers",
        "16",
        "--ratios",
        args.slow_matrix_ratios,
        "--workers",
        args.slow_matrix_workers,
        "--base-port",
        str(args.slow_matrix_base_port),
        "--port-stride",
        "1",
        "--output-dir",
        str(output_dir),
        "--server-stop-mode",
        "signal",
        "--server-ready-timeout",
        str(args.server_ready_timeout),
        "--driver-timeout",
        str(args.driver_timeout),
        "--server-stop-timeout",
        str(args.server_stop_timeout),
        "--min-completeness",
        str(args.min_completeness),
        "--max-goroutines-after",
        str(args.max_goroutines_after),
        "--max-fds-after",
        str(args.max_fds_after),
        "--max-server-rss-peak-kb",
        str(args.max_rss_peak_kb),
        "--max-driver-rss-peak-kb",
        str(args.max_rss_peak_kb),
    ]


def get_path(obj: Any, path: str, default: Any = None) -> Any:
    cur = obj
    for key in path.split("."):
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        else:
            return default
    return cur


def is_nil_like(value: Any) -> bool:
    return str(value).strip() in ("", "nil", "<nil>", "null", "None")


def validate_report_contracts(
    scenario: Dict[str, Any],
    driver_report: Optional[Dict[str, Any]],
    driver_rc: Optional[int],
    server_report: Optional[Dict[str, Any]],
    server_rc: Optional[int],
    limits: Dict[str, Any],
) -> List[str]:
    errors: List[str] = []
    if driver_rc != 0:
        errors.append(f"driver exit code {driver_rc!r} != 0")
    if server_rc != 0:
        errors.append(f"server exit code {server_rc!r} != 0")

    expected_stage = scenario["target"]
    if not isinstance(driver_report, dict):
        errors.append("driver JSON report missing or unreadable")
    else:
        if driver_report.get("role") != "client":
            errors.append(f"driver role {driver_report.get('role')!r} != 'client'")
        if driver_report.get("mode") != "ramp":
            errors.append(f"driver mode {driver_report.get('mode')!r} != 'ramp'")
        stages = driver_report.get("stages")
        if not isinstance(stages, list) or not stages:
            errors.append("driver report has no stages (required target not hit)")
        else:
            got = [st.get("target") for st in stages if isinstance(st, dict)]
            if got != [expected_stage]:
                errors.append(f"stage targets {got} != required [{expected_stage}]")
            last = stages[-1]
            if isinstance(last, dict):
                if last.get("target") != expected_stage:
                    errors.append(
                        f"last stage target {last.get('target')!r} != required {expected_stage}"
                    )
                if last.get("connected") != expected_stage:
                    errors.append(
                        f"last stage connected {last.get('connected')!r} != required {expected_stage}"
                    )
        final = driver_report.get("final")
        if not isinstance(final, dict):
            errors.append("driver report missing final section")
        else:
            for field in ("connect_errors", "auth_send_errors", "callback_errors", "server_clients"):
                val = final.get(field)
                if val != 0:
                    errors.append(f"driver final {field}={val!r} != 0")
            if not is_nil_like(final.get("stop_err")):
                errors.append(f"driver final stop_err={final.get('stop_err')!r} not nil")
            if final.get("stop_reason"):
                errors.append(f"driver final stop_reason={final.get('stop_reason')!r} non-empty")

    if not isinstance(server_report, dict):
        errors.append("server JSON report missing or unreadable")
    else:
        if server_report.get("role") != "server":
            errors.append(f"server role {server_report.get('role')!r} != 'server'")
        srv = server_report.get("server")
        if not isinstance(srv, dict):
            errors.append("server report missing 'server' object")
        else:
            if srv.get("write_model") != scenario["write_model"]:
                errors.append(
                    f"server write_model {srv.get('write_model')!r} != {scenario['write_model']!r}"
                )
            if scenario["mode"] == "pool4" and srv.get("write_pool_workers") != scenario["write_workers"]:
                errors.append(
                    f"server write_pool_workers {srv.get('write_pool_workers')!r} "
                    f"!= {scenario['write_workers']}"
                )
            if srv.get("stop_reason") != "signal":
                errors.append(f"server stop_reason {srv.get('stop_reason')!r} != 'signal'")
            if not is_nil_like(srv.get("stop_err")):
                errors.append(f"server stop_err={srv.get('stop_err')!r} not nil")
            for field in ("auth_errors", "server_echo_errors", "callback_errors"):
                val = srv.get(field)
                if val != 0:
                    errors.append(f"server {field}={val!r} != 0")
            stats = srv.get("server_stats")
            if not isinstance(stats, dict):
                errors.append("server report missing server_stats")
            else:
                zero_fields = (
                    "Clients",
                    "Spaces",
                    "StopRemainingClients",
                    "SpaceBroadcastQueueFull",
                    "SpaceBroadcastFailed",
                    "SpaceManagerShadowMismatches",
                    "HeartbeatShadowMismatches",
                    "BudgetAnomalies",
                    "ForceSettledEntries",
                    "WriterPoolWriteErrors",
                    "WriterPoolWriteCloseErrors",
                    "WriterPoolWriteTimeouts",
                    "WriterPoolDrainTimeouts",
                    "WriterPoolForceClosed",
                    "WriterPoolPanics",
                    "WriterPoolPendingClients",
                    "WriterPoolOverflowWorkers",
                )
                for field in zero_fields:
                    val = stats.get(field)
                    if val != 0:
                        errors.append(f"server_stats {field}={val!r} != 0")
                mode_val = stats.get("WriterPoolMode")
                if scenario["mode"] == "pool4":
                    if mode_val != "pool":
                        errors.append(f"server_stats WriterPoolMode={mode_val!r} != 'pool'")
                elif mode_val == "pool":
                    errors.append(f"server_stats WriterPoolMode={mode_val!r} for default path")
            res = srv.get("resources")
            if not isinstance(res, dict):
                errors.append("server report missing resources")
            else:
                g_peak = res.get("goroutines_peak")
                g_after = res.get("goroutines_after")
                rss = res.get("rss_peak_kb")
                fds = res.get("fds")
                if not isinstance(g_peak, (int, float)) or g_peak <= 0:
                    errors.append(f"server goroutines_peak invalid: {g_peak!r}")
                elif g_peak > limits["max_server_goroutines_peak"]:
                    errors.append(
                        f"server goroutines_peak {g_peak} > {limits['max_server_goroutines_peak']}"
                    )
                if not isinstance(g_after, (int, float)) or g_after > limits["max_goroutines_after"]:
                    errors.append(
                        f"server goroutines_after {g_after!r} > {limits['max_goroutines_after']}"
                    )
                if not isinstance(fds, (int, float)) or not (0 < fds <= limits["max_fds_after"]):
                    errors.append(f"server fds_after {fds!r} not in 1..{limits['max_fds_after']}")
                if not isinstance(rss, (int, float)) or rss <= 0:
                    errors.append(f"server rss_peak_kb invalid: {rss!r}")
                elif rss > limits["max_rss_peak_kb"]:
                    errors.append(f"server rss_peak_kb {rss} > {limits['max_rss_peak_kb']}")
    return errors


def verify_slow_matrix_summary(
    summary: Optional[Dict[str, Any]], expected_ids: List[str]
) -> List[str]:
    errors: List[str] = []
    if not isinstance(summary, dict):
        return ["slow matrix summary.json missing or unreadable"]
    cases = summary.get("cases")
    if not isinstance(cases, list) or not cases:
        return ["slow matrix summary has no cases"]
    got_ids = [c.get("id") for c in cases if isinstance(c, dict)]
    missing = [cid for cid in expected_ids if cid not in got_ids]
    if missing:
        errors.append(f"slow matrix missing required cases: {missing}")
    for c in cases:
        if not isinstance(c, dict):
            errors.append("slow matrix case entry is not an object")
            continue
        if c.get("status") != "PASS":
            errs = c.get("errors") or []
            errors.append(f"slow matrix case {c.get('id')} status={c.get('status')!r} errors={errs[:3]}")
    return errors


def expected_slow_case_ids(ratios: str, workers: str) -> List[str]:
    rvals = [int(x.strip()) for x in ratios.split(",") if x.strip()]
    wvals = [int(x.strip()) for x in workers.split(",") if x.strip()]
    return [f"r{r:02d}-w{w}" for r in rvals for w in wvals]


def collect_hardware(repo_root: Path, args: argparse.Namespace) -> Dict[str, Any]:
    cpu_model = ""
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    except OSError:
        cpu_model = platform.processor()
    mem_total_kb = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                mem_total_kb = int(line.split()[1])
                break
    except (OSError, ValueError, IndexError):
        mem_total_kb = None
    go_version = ""
    try:
        proc = subprocess.run(
            [args.go_bin, "env", "GOVERSION"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=20,
        )
        if proc.returncode == 0:
            go_version = proc.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        go_version = ""
    runner = {
        "github_actions": os.environ.get("GITHUB_ACTIONS", ""),
        "runner_os": os.environ.get("RUNNER_OS", ""),
        "runner_arch": os.environ.get("RUNNER_ARCH", ""),
        "runner_environment": os.environ.get("RUNNER_ENVIRONMENT", ""),
        "runner_name": os.environ.get("RUNNER_NAME", ""),
        "image_os": os.environ.get("ImageOS", ""),
        "image_version": os.environ.get("ImageVersion", ""),
        "ci": os.environ.get("CI", ""),
    }
    return {
        "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "platform": platform.platform(),
        "system": platform.system(),
        "machine": platform.machine(),
        "cpu_model": cpu_model,
        "cpu_count": os.cpu_count(),
        "kernel_release": platform.release(),
        "kernel_version": platform.version(),
        "mem_total_kb": mem_total_kb,
        "go_version": go_version,
        "runner": runner,
    }


def write_hardware(hw: Dict[str, Any], output_dir: Path) -> None:
    (output_dir / "hardware.json").write_text(
        json.dumps(hw, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    lines = [
        f"generated_at: {hw.get('generated_at')}",
        f"platform: {hw.get('platform')}",
        f"system/machine: {hw.get('system')}/{hw.get('machine')}",
        f"cpu_model: {hw.get('cpu_model')}",
        f"cpu_count: {hw.get('cpu_count')}",
        f"kernel: {hw.get('kernel_release')} ({hw.get('kernel_version')})",
        f"mem_total_kb: {hw.get('mem_total_kb')}",
        f"go_version: {hw.get('go_version')}",
    ]
    for key, value in (hw.get("runner") or {}).items():
        lines.append(f"runner.{key}: {value}")
    (output_dir / "hardware.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_command_to_file(
    cmd: List[str],
    cwd: Path,
    log_path: Path,
    timeout: float,
) -> Tuple[int, str]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("wb") as fh:
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(cwd),
                stdout=fh,
                stderr=subprocess.STDOUT,
                timeout=timeout,
            )
            return proc.returncode, ""
        except subprocess.TimeoutExpired:
            return 124, f"timeout after {timeout}s: {shlex.join(cmd)}"
        except OSError as exc:
            return 127, f"failed to start {cmd[0]!r}: {exc}"


def wait_ready(
    stdout_path: Path, marker: str, proc: subprocess.Popen, timeout: float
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
            return False, f"timeout after {timeout}s waiting for {marker!r}"
        time.sleep(0.05)


def stop_process(proc: Optional[subprocess.Popen], signal_first: bool, timeout: float) -> Tuple[Optional[int], str]:
    if proc is None:
        return None, "process not started"
    if proc.poll() is not None:
        return proc.returncode, ""
    if signal_first:
        try:
            proc.send_signal(signal.SIGINT)
        except ProcessLookupError:
            return proc.wait(timeout=1), ""
    try:
        return proc.wait(timeout=timeout), ""
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=10)
        except Exception:
            pass
        return None, f"process did not exit within {timeout}s; killed"


def run_scenario(
    scenario: Dict[str, Any],
    args: argparse.Namespace,
    repo_root: Path,
    output_dir: Path,
    binary: str,
    config_path: Path,
) -> Dict[str, Any]:
    case_dir = output_dir / "scenarios" / scenario["id"]
    case_dir.mkdir(parents=True, exist_ok=True)
    scenario["dir"] = str(case_dir)
    server_json = case_dir / "server.json"
    server_txt = case_dir / "server.txt"
    server_err = case_dir / "server.stderr.log"
    driver_json = case_dir / "driver.json"
    driver_txt = case_dir / "driver.txt"
    driver_err = case_dir / "driver.stderr.log"
    server_rc_file = case_dir / "server.rc"
    driver_rc_file = case_dir / "driver.rc"
    check_log = case_dir / "check_loadtest.log"

    server_cmd = build_server_command(binary, args, scenario, config_path, server_json)
    driver_cmd = build_driver_command(binary, args, scenario, config_path, driver_json)

    extra_errors: List[str] = []
    server_proc: Optional[subprocess.Popen] = None
    driver_rc: Optional[int] = None
    server_rc: Optional[int] = None
    started = time.time()
    with server_txt.open("wb") as out_f, server_err.open("wb") as err_f:
        try:
            server_proc = subprocess.Popen(
                server_cmd, cwd=str(repo_root), stdout=out_f, stderr=err_f
            )
        except OSError as exc:
            extra_errors.append(f"failed to start server: {exc}")
    if server_proc is not None:
        ready, msg = wait_ready(server_txt, "SERVER_CONFIG", server_proc, args.server_ready_timeout)
        if not ready:
            extra_errors.append(f"server not ready: {msg}")
        else:
            with driver_txt.open("wb") as out_f, driver_err.open("wb") as err_f:
                try:
                    driver_proc = subprocess.Popen(
                        driver_cmd, cwd=str(repo_root), stdout=out_f, stderr=err_f
                    )
                    try:
                        driver_rc = driver_proc.wait(timeout=args.driver_timeout)
                    except subprocess.TimeoutExpired:
                        extra_errors.append(f"driver timeout after {args.driver_timeout}s; killed")
                        driver_proc.kill()
                        driver_proc.wait(timeout=10)
                        driver_rc = 124
                except OSError as exc:
                    extra_errors.append(f"failed to start driver: {exc}")
                    driver_rc = 127
            time.sleep(args.post_driver_grace)
        server_rc, stop_msg = stop_process(server_proc, True, args.server_stop_timeout)
        if stop_msg:
            extra_errors.append(f"server stop: {stop_msg}")
    if driver_rc is None:
        driver_rc = 127
    if server_rc is None:
        server_rc = 127
    server_rc_file.write_text(f"{server_rc}\n", encoding="utf-8")
    driver_rc_file.write_text(f"{driver_rc}\n", encoding="utf-8")

    driver_report = load_json(driver_json)
    server_report = load_json(server_json)
    limits = scenario_limits(scenario, args)
    errors = list(extra_errors)
    errors.extend(
        validate_report_contracts(
            scenario, driver_report, driver_rc, server_report, server_rc, limits
        )
    )

    check_rc = 127
    if not extra_errors:
        check_cmd = build_check_command(args, scenario, driver_json, driver_rc)
        check_rc, check_msg = run_command_to_file(
            check_cmd, repo_root, check_log, args.check_timeout
        )
        if check_msg:
            errors.append(check_msg)
        if check_rc != 0:
            errors.append(
                f"check_loadtest.py failed rc={check_rc} (see {check_log})"
            )
    else:
        errors.append("check_loadtest.py skipped because scenario process failed")

    result = {
        "id": scenario["id"],
        "target": scenario["target"],
        "mode": scenario["mode"],
        "write_model": scenario["write_model"],
        "write_workers": scenario["write_workers"],
        "status": "PASS" if not errors else "FAIL",
        "driver_rc": driver_rc,
        "server_rc": server_rc,
        "check_rc": check_rc,
        "duration_s": round(time.time() - started, 2),
        "errors": errors,
        "dir": str(case_dir),
        "metrics": extract_metrics(driver_report, server_report),
    }
    (case_dir / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return result


def load_json(path: Path) -> Optional[Dict[str, Any]]:
    try:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def extract_metrics(
    driver_report: Optional[Dict[str, Any]], server_report: Optional[Dict[str, Any]]
) -> Dict[str, Any]:
    m: Dict[str, Any] = {}
    if isinstance(driver_report, dict):
        stages = driver_report.get("stages") or []
        stage = stages[-1] if stages and isinstance(stages[-1], dict) else {}
        res = stage.get("resources") or {}
        final = driver_report.get("final") or {}
        m.update(
            {
                "echo_p50_ms": us_to_ms(stage.get("echo_p50_us")),
                "echo_p95_ms": us_to_ms(stage.get("echo_p95_us")),
                "echo_p99_ms": us_to_ms(stage.get("echo_p99_us")),
                "bcast_p50_ms": us_to_ms(stage.get("bcast_p50_us")),
                "bcast_p95_ms": us_to_ms(stage.get("bcast_p95_us")),
                "bcast_p99_ms": us_to_ms(stage.get("bcast_p99_us")),
                "driver_goroutines_peak": res.get("goroutines_peak"),
                "driver_rss_peak_kb": res.get("rss_peak_kb"),
                "driver_goroutines_after": final.get("goroutines_after"),
                "driver_fds_after": final.get("fds"),
            }
        )
    if isinstance(server_report, dict):
        srv = server_report.get("server") or {}
        res = srv.get("resources") or {}
        m.update(
            {
                "server_bcast_p50_ms": us_to_ms(srv.get("server_bcast_p50_us")),
                "server_bcast_p95_ms": us_to_ms(srv.get("server_bcast_p95_us")),
                "server_bcast_p99_ms": us_to_ms(srv.get("server_bcast_p99_us")),
                "server_goroutines_peak": res.get("goroutines_peak"),
                "server_goroutines_after": res.get("goroutines_after"),
                "server_rss_peak_kb": res.get("rss_peak_kb"),
                "server_fds_after": res.get("fds"),
            }
        )
    return m


def us_to_ms(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)):
        return round(float(value) / 1000.0, 3)
    return None


def write_csv(results: List[Dict[str, Any]], path: Path) -> None:
    fields = [
        "id",
        "target",
        "mode",
        "write_model",
        "write_workers",
        "status",
        "driver_rc",
        "server_rc",
        "check_rc",
        "duration_s",
        "echo_p50_ms",
        "echo_p95_ms",
        "echo_p99_ms",
        "bcast_p50_ms",
        "bcast_p95_ms",
        "bcast_p99_ms",
        "server_bcast_p50_ms",
        "server_bcast_p95_ms",
        "server_bcast_p99_ms",
        "driver_goroutines_peak",
        "driver_goroutines_after",
        "driver_rss_peak_kb",
        "server_goroutines_peak",
        "server_goroutines_after",
        "server_rss_peak_kb",
        "server_fds_after",
        "errors",
    ]
    lines = [",".join(fields)]
    for r in results:
        row = []
        for field in fields:
            if field == "errors":
                val = " | ".join(r.get("errors") or [])
            elif field in r:
                val = r.get(field)
            else:
                val = (r.get("metrics") or {}).get(field)
            text = "" if val is None else str(val)
            if any(ch in text for ch in [",", '"', "\n"]):
                text = '"' + text.replace('"', '""') + '"'
            row.append(text)
        lines.append(",".join(row))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def render_report(summary: Dict[str, Any]) -> str:
    lines = ["# Periodic performance gate report", ""]
    hw = summary["hardware"]
    lines += [
        "## Hardware / runner fingerprint",
        "",
        f"- CPU: {hw.get('cpu_model')} ({hw.get('cpu_count')} cores)",
        f"- Kernel: {hw.get('kernel_release')} ({hw.get('kernel_version')})",
        f"- Go: {hw.get('go_version')}",
        f"- Runner: {json.dumps(hw.get('runner'), ensure_ascii=False)}",
        "",
        "## Default vs pool4 scenarios (required target hits)",
        "",
        "| Scenario | Target | Mode | Write model | Status | Driver gor peak | Server gor peak | Server gor after | Server RSS GiB | Echo p99 ms | Bcast p99 ms | Errors |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in summary["scenarios"]:
        m = r.get("metrics") or {}
        rss = m.get("server_rss_peak_kb")
        rss_gib = f"{rss / 1024 / 1024:.2f}" if isinstance(rss, (int, float)) else "n/a"
        lines.append(
            f"| {r['id']} | {r['target']} | {r['mode']} | {r['write_model']} | {r['status']} | "
            f"{m.get('driver_goroutines_peak', 'n/a')} | {m.get('server_goroutines_peak', 'n/a')} | "
            f"{m.get('server_goroutines_after', 'n/a')} | {rss_gib} | "
            f"{m.get('echo_p99_ms', 'n/a')} | {m.get('bcast_p99_ms', 'n/a')} | "
            f"{len(r.get('errors') or [])} |"
        )
    lines += ["", "## Slow consumer matrix", ""]
    sm = summary.get("slow_matrix") or {}
    if not sm:
        lines.append(f"- skipped ({summary.get('slow_matrix_skip_reason') or '--skip-slow-matrix'})")
    else:
        lines.append(f"- status: {sm.get('status')} rc={sm.get('rc')} dir: {sm.get('output_dir')}")
        for err in sm.get("errors") or []:
            lines.append(f"- ERROR: {err}")
    lines += [
        "",
        "## Gate checks",
        "",
        f"- required targets: {summary['required_targets']}",
        f"- required targets hit: {summary['required_targets_hit']}",
        f"- overall status: {summary['status']}",
    ]
    for err in summary.get("errors") or []:
        lines.append(f"- ERROR: {err}")
    return "\n".join(lines) + "\n"


def run_self_test(args: argparse.Namespace) -> None:
    print("SELF-TEST: validating PRF-1 periodic gate generation and checks")
    targets = parse_targets(DEFAULT_TARGETS)
    scenarios = build_scenarios(targets, 18280)
    assert len(scenarios) == 4, f"expected 4 scenarios, got {len(scenarios)}"
    ids = [s["id"] for s in scenarios]
    assert ids == ["default-10000", "pool4-10000", "default-20000", "pool4-20000"], ids
    default_only = build_scenarios([10000, 20000], 18280, include_pool=False)
    assert [s["id"] for s in default_only] == ["default-10000", "default-20000"]
    assert len({s["port"] for s in scenarios}) == 4
    for s in scenarios:
        if s["mode"] == "default":
            assert s["write_model"] == "perconn" and s["write_workers"] == 0
        else:
            assert s["write_model"] == "pool" and s["write_workers"] == 4

    repo_root = repo_root_of(args)
    base_cfg = json.loads((repo_root / DEFAULT_CONFIG).read_text(encoding="utf-8"))
    default_cfg, pool_cfg = generate_runtime_configs(base_cfg, max(targets))
    for key in (
        "heartbeat_scan_mode",
        "space_broadcast_async_enabled",
        "server_clients_shards",
        "writer_pool_enabled",
    ):
        assert key in default_cfg
    assert default_cfg["writer_pool_enabled"] is False
    assert default_cfg["heartbeat_scan_mode"] == "legacy"
    assert default_cfg["space_broadcast_async_enabled"] is False
    assert default_cfg["server_clients_shards"] == 1
    assert default_cfg["max_connections"] >= max(targets) * 2
    assert default_cfg["max_concurrent_on_connect"] >= 1024
    assert pool_cfg["max_concurrent_on_connect"] >= 1024
    high_auth_cfg, _ = generate_runtime_configs({"max_concurrent_on_connect": 2048}, 10000)
    assert high_auth_cfg["max_concurrent_on_connect"] == 2048
    default_auth_cfg, _ = generate_runtime_configs({"max_concurrent_on_connect": 0}, 10000)
    assert default_auth_cfg["max_concurrent_on_connect"] == 1024
    assert pool_cfg["writer_pool_enabled"] is True
    assert pool_cfg["writer_pool_workers"] == 4

    test_args = copy.deepcopy(args)
    test_args.tls = False
    test_args.tls_cert = ""
    test_args.tls_key = ""
    test_args.tls_ca = ""
    test_args.tls_server_name = ""
    test_args._tls_material = None
    test_args.max_server_goroutines_peak = 0
    test_args.max_driver_goroutines_peak = 0
    test_args.max_rss_peak_kb = 4194304
    test_args.max_goroutines_after = 128
    test_args.max_fds_after = 128
    test_args.min_completeness = 99.9
    out_dir = Path("/tmp/prf1-periodic-selftest")
    for s in scenarios:
        srv_cmd = build_server_command(
            "loadtest-bin", test_args, s, out_dir / "default-config.json", out_dir / "server.json"
        )
        drv_cmd = build_driver_command(
            "loadtest-bin", test_args, s, out_dir / "default-config.json", out_dir / "driver.json"
        )
        joined = " ".join(srv_cmd + drv_cmd)
        assert srv_cmd[srv_cmd.index("-role") + 1] == "server"
        assert drv_cmd[drv_cmd.index("-role") + 1] == "client"
        assert drv_cmd[drv_cmd.index("-mode") + 1] == "ramp"
        assert drv_cmd[drv_cmd.index("-stages") + 1] == str(s["target"])
        assert srv_cmd[srv_cmd.index("-write-model") + 1] == s["write_model"]
        if s["mode"] == "pool4":
            assert srv_cmd[srv_cmd.index("-write-workers") + 1] == "4"
        else:
            assert "-write-workers" not in srv_cmd
        for forbidden in (
            "-tls",
            "-mtls",
            "-sni",
            "-tls-cert",
            "-tls-key",
            "-cert",
            "-key",
            "-client-ca",
            "-server-name",
        ):
            assert forbidden not in joined
        assert drv_cmd[drv_cmd.index("-server-url") + 1].startswith("ws://127.0.0.1:")
        check_cmd = build_check_command(
            test_args, s, out_dir / "driver.json", 0
        )
        assert check_cmd[1].endswith("check_loadtest.py")
        assert check_cmd[check_cmd.index("--kind") + 1] == "ramp"
        assert check_cmd[check_cmd.index("--role") + 1] == "client"
        assert check_cmd[check_cmd.index("--expected-stages") + 1] == str(s["target"])
        assert "--max-goroutines-peak" in check_cmd
        assert "--max-goroutines-after-slack" in check_cmd
        limits = scenario_limits(s, test_args)
        assert drv_cmd[drv_cmd.index("-max-goroutines") + 1] == str(
            limits["max_driver_goroutines_stop"]
        )
        assert int(drv_cmd[drv_cmd.index("-max-goroutines") + 1]) > limits[
            "max_driver_goroutines_peak"
        ]

    for target in (10000, 20000, 50000):
        probe_limits = scenario_limits({"target": target}, test_args)
        assert probe_limits["max_server_goroutines_peak"] == 3 * target + 2000
        assert probe_limits["max_driver_goroutines_stop"] >= 150000
        assert probe_limits["max_driver_goroutines_stop"] > 3 * target

    tls_args = copy.deepcopy(test_args)
    tls_args.tls = True
    tls_material = {
        "cert": "/tmp/prf1-tls-selftest/server.crt",
        "key": "/tmp/prf1-tls-selftest/server.key",
        "ca": "/tmp/prf1-tls-selftest/ca.crt",
        "server_name": "localhost",
        "temp_dir": None,
        "generated": False,
    }
    tls_args._tls_material = tls_material
    for s in scenarios:
        srv_tls = build_server_command(
            "loadtest-bin", tls_args, s, out_dir / "default-config.json", out_dir / "server.json"
        )
        drv_tls = build_driver_command(
            "loadtest-bin", tls_args, s, out_dir / "default-config.json", out_dir / "driver.json"
        )
        assert srv_tls[srv_tls.index("-cert") + 1] == tls_material["cert"]
        assert srv_tls[srv_tls.index("-key") + 1] == tls_material["key"]
        assert "-client-ca" not in srv_tls
        assert drv_tls[drv_tls.index("-server-url") + 1].startswith("wss://127.0.0.1:")
        assert drv_tls[drv_tls.index("-client-ca") + 1] == tls_material["ca"]
        assert drv_tls[drv_tls.index("-server-name") + 1] == "localhost"
        assert "-cert" not in drv_tls and "-key" not in drv_tls
        assert "ws://" not in " ".join(srv_tls + drv_tls)
    no_sni_args = copy.deepcopy(tls_args)
    no_sni_args._tls_material = dict(tls_material, server_name="")
    drv_no_sni = build_driver_command(
        "loadtest-bin", no_sni_args, scenarios[0], out_dir / "default-config.json", out_dir / "driver.json"
    )
    assert "-server-name" not in drv_no_sni
    assert no_sni_args._tls_material["ca"] == tls_material["ca"]
    gen_cmd = build_self_signed_cert_command(
        "openssl", Path("/tmp/prf1-tls-selftest/server.crt"), Path("/tmp/prf1-tls-selftest/server.key")
    )
    joined_gen = " ".join(gen_cmd)
    assert "subjectAltName=DNS:localhost,IP:127.0.0.1" in joined_gen
    assert "/tmp/prf1-tls-selftest/server.crt" in gen_cmd
    assert "/tmp/prf1-tls-selftest/server.key" in gen_cmd

    slow_cmd = build_slow_matrix_command(test_args, repo_root, "loadtest-bin", out_dir / "slow")
    joined_slow = " ".join(slow_cmd)
    for flag in (
        "--loadtest-bin",
        "--profile",
        "--clients",
        "--stages",
        "--ratios",
        "--workers",
        "--output-dir",
        "--server-stop-mode",
        "--driver-timeout",
        "--max-goroutines-after",
        "--max-fds-after",
        "--max-server-rss-peak-kb",
        "--max-driver-rss-peak-kb",
    ):
        assert flag in joined_slow, f"missing slow matrix flag {flag}"
    assert test_args.slow_matrix_ratios == DEFAULT_RATIOS
    assert test_args.slow_matrix_workers == DEFAULT_WORKERS

    # Synthetic valid report contract acceptance and failure mutations.
    scenario = scenarios[1]
    limits = scenario_limits(scenario, test_args)
    driver = {
        "role": "client",
        "mode": "ramp",
        "stages": [
            {
                "target": 20000,
                "connected": 20000,
                "status": "pass",
                "reason": "",
            }
        ],
        "final": {
            "connect_errors": 0,
            "auth_send_errors": 0,
            "callback_errors": 0,
            "server_clients": 0,
            "stop_err": "<nil>",
            "stop_reason": "",
        },
    }
    driver["stages"][0]["target"] = scenario["target"]
    driver["stages"][0]["connected"] = scenario["target"]
    server = {
        "role": "server",
        "server": {
            "write_model": "pool",
            "write_pool_workers": 4,
            "stop_reason": "signal",
            "stop_err": "<nil>",
            "auth_errors": 0,
            "server_echo_errors": 0,
            "callback_errors": 0,
            "server_stats": {
                "Clients": 0,
                "Spaces": 0,
                "StopRemainingClients": 0,
                "SpaceBroadcastQueueFull": 0,
                "SpaceBroadcastFailed": 0,
                "SpaceManagerShadowMismatches": 0,
                "HeartbeatShadowMismatches": 0,
                "BudgetAnomalies": 0,
                "ForceSettledEntries": 0,
                "WriterPoolMode": "pool",
                "WriterPoolWriteErrors": 0,
                "WriterPoolWriteCloseErrors": 0,
                "WriterPoolWriteTimeouts": 0,
                "WriterPoolDrainTimeouts": 0,
                "WriterPoolForceClosed": 0,
                "WriterPoolPanics": 0,
                "WriterPoolPendingClients": 0,
                "WriterPoolOverflowWorkers": 0,
            },
            "resources": {
                "goroutines_peak": 1000,
                "goroutines_after": 10,
                "rss_peak_kb": 100000,
                "fds": 10,
            },
        },
    }
    errors = validate_report_contracts(scenario, driver, 0, server, 0, limits)
    assert not errors, f"valid synthetic report failed: {errors}"

    def expect_fail(mutator, needle: str) -> None:
        d = copy.deepcopy(driver)
        sr = copy.deepcopy(server)
        drc, src = mutator(d, sr)
        errs = validate_report_contracts(scenario, d, drc, sr, src, limits)
        joined = " | ".join(errs)
        assert errs, f"expected failure containing {needle!r}"
        assert needle in joined, f"expected {needle!r} in {joined}"

    def missing_target(d, sr):
        d["stages"] = []
        return 0, 0

    expect_fail(missing_target, "required target not hit")

    def wrong_model(d, sr):
        sr["server"]["write_model"] = "perconn"
        return 0, 0

    expect_fail(wrong_model, "write_model")

    def cleanup_leak(d, sr):
        sr["server"]["server_stats"]["Clients"] = 2
        return 0, 0

    expect_fail(cleanup_leak, "server_stats Clients")

    def bad_rc(d, sr):
        return 1, 0

    expect_fail(bad_rc, "driver exit code")

    # Slow matrix summary verification.
    ids_expected = expected_slow_case_ids("0,1,5,10", "1,4,8,16")
    assert len(ids_expected) == 16
    good_summary = {"cases": [{"id": cid, "status": "PASS", "errors": []} for cid in ids_expected]}
    assert not verify_slow_matrix_summary(good_summary, ids_expected)
    bad_summary = copy.deepcopy(good_summary)
    bad_summary["cases"] = bad_summary["cases"][:-1]
    e = verify_slow_matrix_summary(bad_summary, ids_expected)
    assert any("missing required cases" in x for x in e), e
    bad_status = copy.deepcopy(good_summary)
    bad_status["cases"][0]["status"] = "FAIL"
    e = verify_slow_matrix_summary(bad_status, ids_expected)
    assert any("status='FAIL'" in x for x in e), e

    hw = collect_hardware(repo_root, test_args)
    for key in ("platform", "cpu_model", "kernel_release", "go_version", "runner"):
        assert key in hw
    print("SELF-TEST: scenario/config/command/gate generation OK")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--repo-root", default="")
    parser.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--targets", default=DEFAULT_TARGETS, help="comma-separated ramp targets")
    parser.add_argument("--go-bin", default="go")
    parser.add_argument("--loadtest-bin", default="", help="existing loadtest binary; default builds under output bin/")
    parser.add_argument("--config", default=DEFAULT_CONFIG, help="base default config derived for runtime configs")
    parser.add_argument("--check-script", default=".github/scripts/check_loadtest.py")
    parser.add_argument("--slow-matrix-script", default=".github/scripts/run_slow_consumer_matrix.py")
    parser.add_argument("--hold", default="5s")
    parser.add_argument("--send-interval", default="2s")
    parser.add_argument("--broadcast-interval", default="1s")
    parser.add_argument("--stats-interval", default="2s")
    parser.add_argument("--ramp-workers", type=int, default=32)
    parser.add_argument("--source-ips", default=DEFAULT_SOURCE_IPS)
    parser.add_argument("--base-port", type=int, default=18280)
    parser.add_argument("--min-completeness", type=float, default=99.9)
    parser.add_argument("--max-server-goroutines-peak", type=int, default=0)
    parser.add_argument("--max-driver-goroutines-peak", type=int, default=0)
    parser.add_argument("--max-rss-peak-kb", type=int, default=4194304)
    parser.add_argument("--max-goroutines-after", type=int, default=128)
    parser.add_argument("--max-fds-after", type=int, default=128)
    parser.add_argument("--server-ready-timeout", type=float, default=60.0)
    parser.add_argument("--driver-timeout", type=float, default=900.0)
    parser.add_argument("--server-stop-timeout", type=float, default=60.0)
    parser.add_argument(
        "--post-driver-grace",
        type=float,
        default=5.0,
        help=(
            "seconds to wait after the driver exits before signalling server stop, "
            "so client close/write-queue drain can finish instead of being force "
            "closed by the stop signal (default 5.0)"
        ),
    )
    parser.add_argument("--check-timeout", type=float, default=60.0)
    parser.add_argument("--build-timeout", type=float, default=300.0)
    parser.add_argument("--slow-matrix-timeout", type=float, default=7200.0)
    parser.add_argument("--slow-matrix-stage", type=int, default=10000)
    parser.add_argument("--slow-matrix-ratios", default=DEFAULT_RATIOS)
    parser.add_argument("--slow-matrix-workers", default=DEFAULT_WORKERS)
    parser.add_argument("--slow-matrix-base-port", type=int, default=18180)
    parser.add_argument("--skip-slow-matrix", action="store_true")
    parser.add_argument(
        "--skip-pool4",
        action="store_true",
        help=(
            "run only the default per-connection scenario (skip pool4); used for "
            "high-connection baselines where pool4 with legacy sync broadcast is "
            "documented separately"
        ),
    )
    parser.add_argument(
        "--tls",
        action="store_true",
        help="enable wss/TLS for scenarios (default off: plain ws); generates a temporary self-signed cert/key if --tls-cert/--tls-key are omitted",
    )
    parser.add_argument("--tls-cert", default="", help="server TLS cert path for --tls")
    parser.add_argument("--tls-key", default="", help="server TLS key path for --tls")
    parser.add_argument(
        "--tls-ca",
        default="",
        help="client CA/trust cert path for --tls (default: --tls-cert; requires --tls-cert/--tls-key)",
    )
    parser.add_argument(
        "--tls-server-name", default="", help="optional client -server-name SNI override for --tls"
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    return parser


def validate_args(args: argparse.Namespace) -> None:
    if not tls_enabled(args):
        if any(
            getattr(args, name, "")
            for name in ("tls_cert", "tls_key", "tls_ca", "tls_server_name")
        ):
            raise SystemExit(
                "--tls-cert/--tls-key/--tls-ca/--tls-server-name require --tls"
            )
    else:
        if bool(args.tls_cert) != bool(args.tls_key):
            raise SystemExit("--tls-cert and --tls-key must be provided together")
        if args.tls_ca and not args.tls_cert:
            raise SystemExit("--tls-ca requires --tls-cert and --tls-key")
    if args.ramp_workers <= 0:
        raise SystemExit("--ramp-workers must be positive")
    if not (0 < args.min_completeness <= 100):
        raise SystemExit("--min-completeness must be in (0,100]")
    for name in (
        "max_goroutines_after",
        "max_fds_after",
        "max_rss_peak_kb",
        "server_ready_timeout",
        "driver_timeout",
        "server_stop_timeout",
        "check_timeout",
        "build_timeout",
        "slow_matrix_timeout",
    ):
        if getattr(args, name) <= 0:
            raise SystemExit(f"--{name.replace('_', '-')} must be positive")
    if args.slow_matrix_stage <= 0:
        raise SystemExit("--slow-matrix-stage must be positive")
    if args.post_driver_grace < 0:
        raise SystemExit("--post-driver-grace must be >= 0")


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        run_self_test(args)
        return 0
    validate_args(args)
    repo_root = repo_root_of(args)
    output_dir = resolve_path(args.output_dir, repo_root)
    targets = parse_targets(args.targets)
    scenarios = build_scenarios(
        targets, args.base_port, include_pool=not args.skip_pool4
    )
    binary = args.loadtest_bin or str(output_dir / "bin" / "loadtest")
    base_cfg = json.loads(resolve_path(args.config, repo_root).read_text(encoding="utf-8"))
    default_cfg, pool_cfg = generate_runtime_configs(base_cfg, max(targets))
    config_paths = {
        "default": output_dir / "configs" / "default-config.json",
        "pool4": output_dir / "configs" / "pool4-config.json",
    }

    if args.dry_run:
        tls_material = resolve_tls_material(args, repo_root, generate=False)
        args._tls_material = tls_material
        run_self_test(args)
        print("DRY-RUN: no processes started and no files written")
        print(f"repo_root: {repo_root}")
        print(f"output_dir: {output_dir}")
        print(f"targets: {targets}")
        print(f"configs: default={config_paths['default']} pool4={config_paths['pool4']}")
        if tls_material is not None:
            if tls_material.get("generated"):
                tls_state = "temporary self-signed cert generated at runtime with openssl; not created in dry-run"
            else:
                tls_state = "user-provided cert/key"
            print(
                f"tls: enabled ({tls_state}) cert={tls_material['cert']} "
                f"key={tls_material['key']} ca={tls_material['ca']}"
                + (
                    f" server_name={tls_material['server_name']}"
                    if tls_material.get("server_name")
                    else ""
                )
            )
        print(
            "default config pinned: writer_pool_enabled=false heartbeat_scan_mode=legacy "
            f"space_broadcast_async_enabled=false server_clients_shards=1 max_connections={default_cfg['max_connections']}"
        )
        print("pool4 config pinned: writer_pool_enabled=true writer_pool_workers=4")
        if not args.loadtest_bin:
            print(f"build: {shlex.join([args.go_bin, 'build', '-o', binary, './scripts/loadtest'])}")
        for scenario in scenarios:
            case_dir = output_dir / "scenarios" / scenario["id"]
            cfg = config_paths[scenario["mode"]]
            srv = build_server_command(binary, args, scenario, cfg, case_dir / "server.json")
            drv = build_driver_command(binary, args, scenario, cfg, case_dir / "driver.json")
            chk = build_check_command(args, scenario, case_dir / "driver.json", 0)
            limits = scenario_limits(scenario, args)
            print("")
            print(f"[{scenario['id']}] target={scenario['target']} mode={scenario['mode']} port={scenario['port']}")
            print(f"  server: {shlex.join(srv)}")
            print(f"  driver: {shlex.join(drv)}")
            print(f"  check:  {shlex.join(chk)}")
            print(
                f"  limits: server_gor_peak={limits['max_server_goroutines_peak']} "
                f"driver_gor_peak={limits['max_driver_goroutines_peak']} "
                f"rss_peak_kb={limits['max_rss_peak_kb']} gor_after={limits['max_goroutines_after']}"
            )
        if args.skip_slow_matrix:
            print("")
            print("slow matrix: skipped (--skip-slow-matrix)")
        elif args.tls:
            print("")
            print("slow matrix: skipped (--tls: slow matrix script has no TLS flags)")
        else:
            print("")
            print(
                f"slow matrix: {shlex.join(build_slow_matrix_command(args, repo_root, binary, output_dir / 'slow-matrix'))}"
            )
        print("")
        print(f"DRY-RUN plan: {len(scenarios)} scenarios")
        return 0

    if args.loadtest_bin and not Path(args.loadtest_bin).exists():
        print(f"ERROR: loadtest binary not found: {args.loadtest_bin}", file=sys.stderr)
        return 1

    tls_material = resolve_tls_material(args, repo_root, generate=True)
    args._tls_material = tls_material
    if tls_material is not None and tls_material.get("temp_dir"):
        atexit.register(cleanup_tls_material, tls_material)
        print(
            f"tls: generated temporary self-signed cert {tls_material['cert']} "
            f"(temp dir cleaned up on exit)"
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "configs").mkdir(parents=True, exist_ok=True)
    config_paths["default"].write_text(
        json.dumps(default_cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    config_paths["pool4"].write_text(
        json.dumps(pool_cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    hw = collect_hardware(repo_root, args)
    write_hardware(hw, output_dir)

    errors: List[str] = []
    if not args.loadtest_bin:
        binary_path = Path(binary)
        binary_path.parent.mkdir(parents=True, exist_ok=True)
        build_rc, build_msg = run_command_to_file(
            [args.go_bin, "build", "-o", str(binary_path), "./scripts/loadtest"],
            repo_root,
            output_dir / "build-loadtest.log",
            args.build_timeout,
        )
        if build_rc != 0 or not binary_path.exists():
            msg = f"go build scripts/loadtest failed rc={build_rc}: {build_msg}"
            errors.append(msg)
            print(f"ERROR: {msg}", file=sys.stderr)
            summary = {
                "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "status": "FAIL",
                "required_targets": [s["id"] for s in scenarios],
                "required_targets_hit": [],
                "hardware": hw,
                "scenarios": [],
                "slow_matrix": {},
                "errors": errors,
            }
            (output_dir / "summary.json").write_text(
                json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            (output_dir / "report.md").write_text(render_report(summary), encoding="utf-8")
            cleanup_tls_material(tls_material)
            return 1

    results: List[Dict[str, Any]] = []
    for scenario in scenarios:
        print(f"=== scenario {scenario['id']} target={scenario['target']} mode={scenario['mode']} ===", flush=True)
        result = run_scenario(
            scenario,
            args,
            repo_root,
            output_dir,
            binary,
            config_paths[scenario["mode"]],
        )
        results.append(result)
        print(
            f"{scenario['id']}: {result['status']} rc(driver/server/check)="
            f"{result['driver_rc']}/{result['server_rc']}/{result['check_rc']} "
            f"errors={len(result['errors'])}",
            flush=True,
        )
        for err in result["errors"]:
            print(f"ERROR [{scenario['id']}]: {err}", file=sys.stderr)
        if result["status"] != "PASS":
            errors.append(f"{scenario['id']}: {result['errors'][0] if result['errors'] else 'failed'}")

    slow_info: Dict[str, Any] = {}
    slow_skip_reason = ""
    if args.skip_slow_matrix:
        print("slow matrix: skipped (--skip-slow-matrix)")
    elif args.tls:
        slow_skip_reason = "--tls: slow matrix script has no TLS flags"
        print(f"slow matrix: skipped ({slow_skip_reason})")
    else:
        slow_dir = output_dir / "slow-matrix"
        slow_cmd = build_slow_matrix_command(args, repo_root, binary, slow_dir)
        print(f"=== slow consumer matrix -> {slow_dir} ===", flush=True)
        slow_rc, slow_msg = run_command_to_file(
            slow_cmd, repo_root, output_dir / "slow-matrix.log", args.slow_matrix_timeout
        )
        slow_errors: List[str] = []
        if slow_msg:
            slow_errors.append(slow_msg)
        if slow_rc != 0:
            slow_errors.append(f"slow matrix script failed rc={slow_rc} (see slow-matrix.log)")
        expected_ids = expected_slow_case_ids(
            args.slow_matrix_ratios, args.slow_matrix_workers
        )
        summary_data = load_json(slow_dir / "summary.json")
        slow_errors.extend(verify_slow_matrix_summary(summary_data, expected_ids))
        if not (slow_dir / "report.md").exists():
            slow_errors.append("slow matrix report.md missing")
        slow_info = {
            "status": "PASS" if not slow_errors else "FAIL",
            "rc": slow_rc,
            "output_dir": str(slow_dir),
            "command": slow_cmd,
            "required_cases": expected_ids,
            "errors": slow_errors,
        }
        if slow_errors:
            errors.extend(f"slow_matrix: {e}" for e in slow_errors)
            for err in slow_errors:
                print(f"ERROR [slow_matrix]: {err}", file=sys.stderr)
        else:
            print(f"slow matrix: PASS ({len(expected_ids)} cases)", flush=True)

    # Required target hits are explicitly tied to successful report + stage check.
    required_hit = [r["id"] for r in results if r["status"] == "PASS"]
    missing_required = [s["id"] for s in scenarios if s["id"] not in required_hit]
    if missing_required:
        errors.append(f"required target scenarios not hit/passed: {missing_required}")

    status = "PASS" if not errors else "FAIL"
    summary = {
        "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "status": status,
        "required_targets": [s["id"] for s in scenarios],
        "required_targets_hit": required_hit,
        "hardware": hw,
        "configs": {
            "default": {
                "file": str(config_paths["default"]),
                "writer_pool_enabled": default_cfg["writer_pool_enabled"],
                "heartbeat_scan_mode": default_cfg["heartbeat_scan_mode"],
                "space_broadcast_async_enabled": default_cfg["space_broadcast_async_enabled"],
                "server_clients_shards": default_cfg["server_clients_shards"],
                "max_connections": default_cfg["max_connections"],
            },
            "pool4": {
                "file": str(config_paths["pool4"]),
                "writer_pool_enabled": pool_cfg["writer_pool_enabled"],
                "writer_pool_workers": pool_cfg["writer_pool_workers"],
                "heartbeat_scan_mode": pool_cfg["heartbeat_scan_mode"],
                "space_broadcast_async_enabled": pool_cfg["space_broadcast_async_enabled"],
                "server_clients_shards": pool_cfg["server_clients_shards"],
                "max_connections": pool_cfg["max_connections"],
            },
        },
        "scenarios": results,
        "slow_matrix": slow_info,
        "errors": errors,
    }
    if slow_skip_reason:
        summary["slow_matrix_skip_reason"] = slow_skip_reason
    (output_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    write_csv(results, output_dir / "metrics.csv")
    report_text = render_report(summary)
    (output_dir / "report.md").write_text(report_text, encoding="utf-8")
    print("")
    print(report_text, end="")
    print(f"wrote summary: {output_dir / 'summary.json'}")
    print(f"wrote report: {output_dir / 'report.md'}")
    print(f"wrote csv: {output_dir / 'metrics.csv'}")
    cleanup_tls_material(tls_material)
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
