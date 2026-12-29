#!/usr/bin/env python3
"""Local mTLS + SNI certificate-reload soak harness for scripts/loadtest.

The harness only uses the Python 3 standard library (plus the `openssl` and
`go` binaries already required by the repository):

* generates a temporary CA, server cert (SAN: localhost / 127.0.0.1 / custom
  SNI), client cert signed by the same CA, and a second server cert/key set;
* builds a temporary strict JSON config from example/config.security.json;
* starts the loadtest `server` and `client` roles in separate processes with
  mTLS + SNI flags, atomically replaces the served cert/key files during the
  ramp, and probes the TLS certificate presented by the server after each
  rotation;
* validates the driver report with .github/scripts/check_loadtest.py and
  checks the server report's error counters, cleanup counters, writer pool
  counters and goroutine/FD rollback;
* normalizes the evidence server/driver JSON + TXT, rotation log, config copy
  and sha256 manifest into the output directory.

This is a local loopback harness only.  It does not replace deployment-side
long soak / real certificates / proxies / expiry-recovery validation.
"""

import argparse
import copy
import datetime
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECK_LOADTEST = REPO_ROOT / ".github" / "scripts" / "check_loadtest.py"


class SoakError(RuntimeError):
    pass


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_duration(text, label):
    if isinstance(text, (int, float)):
        return float(text)
    raw = str(text).strip()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h)?", raw)
    if not m:
        raise SoakError(f"invalid duration for {label}: {text!r}")
    value = float(m.group(1))
    unit = m.group(2) or "s"
    factor = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}[unit]
    return value * factor


def normalize_serial(value):
    text = str(value or "").strip().lower().replace(":", "")
    if text.startswith("0x"):
        text = text[2:]
    return text.lstrip("0") or "0"


def run_openssl(args, cwd=None):
    cmd = ["openssl", *args]
    cp = subprocess.run(cmd, cwd=cwd, text=True, capture_output=True)
    if cp.returncode != 0:
        raise SoakError(
            f"openssl command failed (rc={cp.returncode}): {shlex.join(cmd)}\n"
            f"stdout:\n{cp.stdout}\nstderr:\n{cp.stderr}"
        )
    return cp.stdout


def cert_info_from_pem(path):
    out = run_openssl(["x509", "-in", str(path), "-noout", "-serial", "-subject", "-fingerprint", "-sha256"])
    serial = ""
    subject = ""
    fingerprint = ""
    for line in out.splitlines():
        if line.startswith("serial="):
            serial = line.split("=", 1)[1].strip()
        elif line.startswith("subject="):
            subject = line.split("=", 1)[1].strip()
        elif "Fingerprint=" in line:
            fingerprint = line.split("=", 1)[1].strip()
    if not serial:
        raise SoakError(f"failed to parse serial from openssl x509 output for {path}: {out!r}")
    return {
        "serial": serial,
        "serial_normalized": normalize_serial(serial),
        "subject": subject,
        "fingerprint_sha256": fingerprint,
        "sha256": sha256_file(path),
    }


def cert_info_from_der(path):
    out = run_openssl(
        ["x509", "-inform", "DER", "-in", str(path), "-noout", "-serial", "-subject", "-fingerprint", "-sha256"]
    )
    serial = ""
    subject = ""
    fingerprint = ""
    for line in out.splitlines():
        if line.startswith("serial="):
            serial = line.split("=", 1)[1].strip()
        elif line.startswith("subject="):
            subject = line.split("=", 1)[1].strip()
        elif "Fingerprint=" in line:
            fingerprint = line.split("=", 1)[1].strip()
    if not serial:
        raise SoakError(f"failed to parse serial from openssl x509 DER output: {out!r}")
    return {
        "serial": serial,
        "serial_normalized": normalize_serial(serial),
        "subject": subject,
        "fingerprint_sha256": fingerprint,
    }


def generate_pki(tmp_dir, sni):
    tmp_dir = Path(tmp_dir)
    ca_key = tmp_dir / "ca.key"
    ca_cert = tmp_dir / "ca.crt"
    run_openssl(
        [
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            str(ca_key),
            "-out",
            str(ca_cert),
            "-days",
            "2",
            "-subj",
            "/CN=wsx-loadtest-mtls-ca",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign,digitalSignature",
        ],
        cwd=tmp_dir,
    )

    def make_leaf(name, cn, serial_hex, ext_lines):
        key = tmp_dir / f"{name}.key"
        csr = tmp_dir / f"{name}.csr"
        crt = tmp_dir / f"{name}.crt"
        ext = tmp_dir / f"{name}.ext"
        run_openssl(
            [
                "req",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-keyout",
                str(key),
                "-out",
                str(csr),
                "-subj",
                f"/CN={cn}",
            ],
            cwd=tmp_dir,
        )
        ext.write_text("\n".join(ext_lines) + "\n", encoding="utf-8")
        run_openssl(
            [
                "x509",
                "-req",
                "-in",
                str(csr),
                "-CA",
                str(ca_cert),
                "-CAkey",
                str(ca_key),
                "-set_serial",
                serial_hex,
                "-out",
                str(crt),
                "-days",
                "2",
                "-extfile",
                str(ext),
            ],
            cwd=tmp_dir,
        )
        os.chmod(key, 0o600)
        return key, crt

    server_ext = [
        "basicConstraints=CA:FALSE",
        "keyUsage=critical,digitalSignature",
        "extendedKeyUsage=serverAuth",
        f"subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:{sni}",
    ]
    client_ext = [
        "basicConstraints=CA:FALSE",
        "keyUsage=critical,digitalSignature",
        "extendedKeyUsage=clientAuth",
    ]
    s1_key, s1_cert = make_leaf("server1", sni, "0x1001", server_ext)
    s2_key, s2_cert = make_leaf("server2", sni, "0x1002", server_ext)
    c_key, c_cert = make_leaf("client", "wsx-loadtest-client", "0x1003", client_ext)

    target_cert = tmp_dir / "server.crt"
    target_key = tmp_dir / "server.key"
    shutil.copyfile(s1_cert, target_cert)
    shutil.copyfile(s1_key, target_key)
    os.chmod(target_cert, 0o644)
    os.chmod(target_key, 0o600)

    pki = {
        "dir": str(tmp_dir),
        "ca_cert": str(ca_cert),
        "ca_key": str(ca_key),
        "client_cert": str(c_cert),
        "client_key": str(c_key),
        "target_cert": str(target_cert),
        "target_key": str(target_key),
        "sets": {
            "server1": {
                "cert": str(s1_cert),
                "key": str(s1_key),
                "info": cert_info_from_pem(s1_cert),
            },
            "server2": {
                "cert": str(s2_cert),
                "key": str(s2_key),
                "info": cert_info_from_pem(s2_cert),
            },
        },
        "client_info": cert_info_from_pem(c_cert),
        "ca_info": cert_info_from_pem(ca_cert),
    }
    return pki


def generate_config(base_config, out_path, port, cert_path, key_path, reload_interval_seconds, min_max_connections):
    base_config = Path(base_config)
    out_path = Path(out_path)
    data = json.loads(base_config.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise SoakError(f"config base {base_config} is not a JSON object")
    base_keys = set(data.keys())
    data["addr"] = f"127.0.0.1:{port}"
    data["require_tls"] = True
    data["tls_reload_interval_seconds"] = int(reload_interval_seconds)
    data["tls_cert_file"] = str(cert_path)
    data["tls_key_file"] = str(key_path)
    try:
        current_max = int(data.get("max_connections", 0))
    except (TypeError, ValueError):
        current_max = 0
    data["max_connections"] = max(current_max, int(min_max_connections))
    if set(data.keys()) != base_keys:
        raise SoakError("generated config keys changed unexpectedly; strict load would reject unknown fields")
    out_path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return data


def atomic_rotate_cert_files(target_cert, target_key, src_cert, src_key, sequence):
    """Copy source cert/key to fresh temp files and os.replace onto stable paths."""
    target_cert = Path(target_cert)
    target_key = Path(target_key)
    started = time.monotonic()
    tmp_cert = target_cert.with_name(f".{target_cert.name}.rot{sequence}.tmp")
    tmp_key = target_key.with_name(f".{target_key.name}.rot{sequence}.tmp")
    try:
        shutil.copyfile(src_cert, tmp_cert)
        shutil.copyfile(src_key, tmp_key)
        os.chmod(tmp_cert, 0o644)
        os.chmod(tmp_key, 0o600)
        # Replace key first then cert; the source pair is copied completely
        # before either rename so readers never see a partially written file.
        os.replace(tmp_key, target_key)
        os.replace(tmp_cert, target_cert)
    finally:
        for leftover in (tmp_cert, tmp_key):
            try:
                leftover.unlink()
            except FileNotFoundError:
                pass
    return (time.monotonic() - started) * 1000.0


def probe_served_cert(port, sni, ca_cert, client_cert, client_key, tmp_dir, timeout=5.0):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_verify_locations(cafile=str(ca_cert))
    ctx.load_cert_chain(certfile=str(client_cert), keyfile=str(client_key))
    with socket.create_connection(("127.0.0.1", int(port)), timeout=timeout) as sock:
        with ctx.wrap_socket(sock, server_hostname=sni) as tls_sock:
            der = tls_sock.getpeercert(binary_form=True)
            version = tls_sock.version()
            cipher = tls_sock.cipher()
    if not der:
        raise SoakError("TLS probe returned no peer certificate")
    fd, der_path = tempfile.mkstemp(prefix="probe-", suffix=".der", dir=str(tmp_dir))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(der)
        info = cert_info_from_der(der_path)
    finally:
        try:
            os.unlink(der_path)
        except FileNotFoundError:
            pass
    info["tls_version"] = version
    info["cipher"] = cipher[0] if cipher else ""
    return info


class Checker:
    def __init__(self, label):
        self.label = label
        self.errors = []

    def fail(self, msg):
        self.errors.append(msg)
        print(f"ERROR [{self.label}]: {msg}", file=sys.stderr)

    def ok(self, msg):
        print(f"OK: [{self.label}] {msg}")

    def require(self, cond, msg):
        if not cond:
            self.fail(msg)
        return bool(cond)

    def get(self, obj, path, default=None, required=True):
        cur = obj
        for key in path.split("."):
            if isinstance(cur, dict) and key in cur:
                cur = cur[key]
                continue
            if required:
                self.fail(f"missing field {path!r} in JSON report")
            return default
        return cur

    def require_zero(self, obj, path, desc=None):
        val = self.get(obj, path)
        if val is None:
            return None
        self.require(
            isinstance(val, (int, float)) and not isinstance(val, bool) and val == 0,
            f"{desc or path} must be 0, got {val!r} (field {path})",
        )
        return val

    def require_nil_string(self, obj, path):
        val = self.get(obj, path)
        if val is None:
            return None
        text = str(val).strip()
        self.require(
            text in ("", "nil", "<nil>", "null"),
            f"must be nil, got {val!r} (field {path})",
        )
        return val


def wait_for_marker(path, marker, proc, timeout, label):
    deadline = time.monotonic() + timeout
    path = Path(path)
    while time.monotonic() < deadline:
        if path.exists():
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                text = ""
            if marker in text:
                return text
        rc = proc.poll()
        if rc is not None:
            text = path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""
            raise SoakError(f"{label} exited before marker {marker!r} (rc={rc})\n{text[-2000:]}")
        time.sleep(0.1)
    raise SoakError(f"timeout waiting for {label} marker {marker!r} after {timeout:.1f}s")


def enrich_driver_for_check_loadtest(driver_report, server_report):
    enriched = copy.deepcopy(driver_report)
    server_stats = {}
    if isinstance(server_report, dict):
        server_obj = server_report.get("server") or {}
        stats = server_obj.get("server_stats")
        if isinstance(stats, dict):
            server_stats = stats
    stages = enriched.get("stages")
    if isinstance(stages, list):
        for stage in stages:
            if isinstance(stage, dict):
                stage.setdefault("server_stats", copy.deepcopy(server_stats))
    return enriched


def validate_driver_report(driver_report, server_report, driver_rc, stages, max_goroutines_peak, tmp_dir, c):
    enriched = enrich_driver_for_check_loadtest(driver_report, server_report)
    enriched_path = Path(tmp_dir) / "driver-check-enriched.json"
    enriched_path.write_text(json.dumps(enriched, indent=2) + "\n", encoding="utf-8")
    cmd = [
        sys.executable,
        str(CHECK_LOADTEST),
        "--kind",
        "ramp",
        "--report",
        str(enriched_path),
        "--rc",
        str(driver_rc),
        "--label",
        "mtls-sni-reload-driver",
        "--min-completeness",
        "100",
        "--max-goroutines-peak",
        str(max_goroutines_peak),
        "--expected-stages",
        ",".join(str(x) for x in stages),
    ]
    cp = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True)
    if cp.stdout:
        print(cp.stdout, end="")
    if cp.stderr:
        print(cp.stderr, end="", file=sys.stderr)
    c.require(cp.returncode == 0, f"check_loadtest.py failed with rc={cp.returncode} (see output above)")

    stages_list = driver_report.get("stages")
    if not isinstance(stages_list, list) or not stages_list:
        c.fail("driver report has no stages")
        stages_list = []
    for idx, st in enumerate(stages_list):
        target = st.get("target")
        prefix = f"driver.stages[{idx}](target={target})"
        for key in ("echo_sent", "echo_recv", "bcast_expected", "bcast_recv"):
            val = st.get(key)
            c.require(
                isinstance(val, (int, float)) and not isinstance(val, bool),
                f"{prefix}: field {key} missing/invalid: {val!r}",
            )
        if all(isinstance(st.get(k), (int, float)) for k in ("echo_sent", "echo_recv")):
            c.require(
                st["echo_recv"] == st["echo_sent"],
                f"{prefix}: echo_recv {st['echo_recv']} != echo_sent {st['echo_sent']} (must be 100%)",
            )
        if all(isinstance(st.get(k), (int, float)) for k in ("bcast_expected", "bcast_recv")):
            c.require(
                st["bcast_recv"] == st["bcast_expected"],
                f"{prefix}: bcast_recv {st['bcast_recv']} != bcast_expected {st['bcast_expected']} (must be 100%)",
            )

    final = driver_report.get("final")
    if not isinstance(final, dict):
        c.fail("driver report missing final object")
        return
    c.require_zero(final, "connect_errors", "driver final connect errors")
    c.require_zero(final, "auth_send_errors", "driver final auth send errors")
    c.require_zero(final, "callback_errors", "driver final callback errors")
    c.require_nil_string(final, "stop_err")
    stop_reason = final.get("stop_reason", "")
    c.require(not stop_reason, f"driver final stop_reason {stop_reason!r} is non-empty")
    c.require_zero(final, "server_clients", "driver final server_clients")
    if "server_spaces" in final:
        c.require_zero(final, "server_spaces", "driver final server_spaces")
    if stages_list:
        c.require(
            final.get("clients_total") == stages[-1],
            f"driver final clients_total {final.get('clients_total')!r} != last stage {stages[-1]}",
        )
    gbase = final.get("goroutines_base")
    gafter = final.get("goroutines_after")
    if isinstance(gafter, (int, float)) and gafter > 0:
        limit = max((gbase if isinstance(gbase, (int, float)) else 16) + 4, 16)
        c.require(gafter <= limit, f"driver goroutines_after {gafter} did not roll back (limit {limit}, base {gbase!r})")
    else:
        c.fail(f"driver goroutines_after invalid: {gafter!r}")
    fds = final.get("fds")
    c.require(
        isinstance(fds, (int, float)) and 0 < fds <= 32,
        f"driver final fds {fds!r} did not roll back (expected 1..32)",
    )


def validate_server_report(server_report, server_rc, stages, c):
    c.require(server_rc == 0, f"server exit code {server_rc} != 0")
    if not isinstance(server_report, dict):
        c.fail("server JSON report is missing or not an object")
        return
    c.require(server_report.get("role") == "server", f"server report role={server_report.get('role')!r} != 'server'")
    srv = server_report.get("server")
    if not isinstance(srv, dict):
        c.fail("server JSON report missing server object")
        return
    c.require_nil_string(srv, "stop_err")
    stop_reason = srv.get("stop_reason")
    c.require(stop_reason == "duration", f"server stop_reason={stop_reason!r} != 'duration' (server-duration must cover driver)")
    c.require_zero(srv, "auth_errors", "server auth errors")
    c.require_zero(srv, "server_echo_errors", "server echo errors")
    c.require_zero(srv, "callback_errors", "server callback errors")
    c.require_zero(srv, "broadcast_errors", "server broadcast errors")
    c.require_zero(srv, "server_writer_write_errors", "server writer write errors")
    c.require_zero(srv, "server_writer_write_close_errors", "server writer close-window write errors")
    c.require_zero(srv, "server_writer_pending_clients", "server writer pending clients")
    auth_ok = srv.get("auth_ok")
    c.require(
        isinstance(auth_ok, (int, float)) and not isinstance(auth_ok, bool) and auth_ok >= max(stages),
        f"server auth_ok {auth_ok!r} < max stage {max(stages)}",
    )
    bcast_attempts = srv.get("broadcast_attempts")
    c.require(
        isinstance(bcast_attempts, (int, float)) and not isinstance(bcast_attempts, bool) and bcast_attempts >= 1,
        f"server broadcast_attempts invalid: {bcast_attempts!r}",
    )

    stats = srv.get("server_stats")
    if not isinstance(stats, dict):
        c.fail("server report missing server_stats")
    else:
        for field in (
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
            "WriterPoolForceClosed",
            "WriterPoolDrainTimeouts",
            "WriterPoolPendingClients",
            "WriterPoolOverflowWorkers",
        ):
            c.require_zero(stats, field, f"server_stats.{field}")

    resources = srv.get("resources")
    if not isinstance(resources, dict):
        c.fail("server report missing resources")
        return
    before = resources.get("goroutines_before")
    peak = resources.get("goroutines_peak")
    after = resources.get("goroutines_after")
    c.require(
        isinstance(after, (int, float)) and after > 0,
        f"server goroutines_after invalid: {after!r}",
    )
    if isinstance(after, (int, float)) and after > 0:
        limit = max((before if isinstance(before, (int, float)) else 16) + 4, 16)
        c.require(after <= limit, f"server goroutines_after {after} did not roll back (limit {limit}, before {before!r})")
        if isinstance(peak, (int, float)):
            c.require(after <= peak, f"server goroutines_after {after} > peak {peak}")
    fds = resources.get("fds")
    baseline_fds = None
    peak_fds = 0
    snapshots = srv.get("snapshots")
    if isinstance(snapshots, list):
        for snap in snapshots:
            if not isinstance(snap, dict):
                continue
            runtime = snap.get("runtime")
            if isinstance(runtime, dict):
                snfds = runtime.get("fds")
                if isinstance(snfds, (int, float)) and snfds > 0:
                    if baseline_fds is None:
                        baseline_fds = snfds
                    peak_fds = max(peak_fds, snfds)
    fds_limit = max(int((baseline_fds if baseline_fds is not None else 8) + 8), 32)
    c.require(
        isinstance(fds, (int, float)) and 0 < fds <= fds_limit,
        f"server final fds {fds!r} did not roll back (expected 1..{fds_limit}, baseline snapshot fds={baseline_fds!r})",
    )
    if isinstance(fds, (int, float)) and peak_fds:
        c.require(fds <= peak_fds, f"server final fds {fds} > snapshot peak fds {peak_fds}")

    c.ok(
        f"server auth_ok={auth_ok}, auth/echo/callback/bcast errors=0, "
        f"Clients={stats.get('Clients')}, Spaces={stats.get('Spaces')}, "
        f"StopRemainingClients={stats.get('StopRemainingClients')}, "
        f"goroutines_after={after}, fds={fds}"
    )


def validate_rotations(rotations, reload_count, allow_reload_not_applied, c):
    entries = rotations.get("entries") or []
    baseline_error = rotations.get("baseline_probe_error")
    c.require(not baseline_error, f"baseline TLS probe failed: {baseline_error}")
    c.require(
        len(entries) == reload_count,
        f"rotation attempts {len(entries)} != requested {reload_count}",
    )
    applied = sum(1 for e in entries if e.get("reload_applied") is True)
    probe_errors = [e for e in entries if e.get("probe_error")]
    c.require(not probe_errors, f"{len(probe_errors)} rotation TLS probe error(s)")
    if not allow_reload_not_applied:
        c.require(
            applied == len(entries) and len(entries) > 0,
            f"reload applied {applied}/{len(entries)} (server did not present the rotated cert; "
            f"pass --allow-reload-not-applied only for functional-only evidence)",
        )
    c.ok(
        f"rotations attempted={len(entries)}, reload_applied={applied}, "
        f"not_applied={len(entries) - applied}, probe_errors={len(probe_errors)}"
    )


def build_plan(args, pki, config_path, server_duration, tmp_dir):
    loadtest_bin = str(args._loadtest_bin_resolved) if args._loadtest_bin_resolved else str(Path(tmp_dir) / "loadtest")
    server_json = args._server_json
    server_txt = args._server_txt
    driver_json = args._driver_json
    driver_txt = args._driver_txt
    server_cmd = [
        loadtest_bin,
        "-role",
        "server",
        "-profile",
        "security",
        "-config",
        str(config_path),
        "-cert",
        pki["target_cert"],
        "-key",
        pki["target_key"],
        "-mtls",
        "-client-ca",
        pki["ca_cert"],
        "-listen",
        f"127.0.0.1:{args.port}",
        "-server-duration",
        f"{server_duration:g}s",
        "-stats-interval",
        args.stats_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-out",
        str(server_json),
    ]
    driver_cmd = [
        loadtest_bin,
        "-role",
        "client",
        "-profile",
        "security",
        "-config",
        str(config_path),
        "-client-ca",
        pki["ca_cert"],
        "-client-cert",
        pki["client_cert"],
        "-client-key",
        pki["client_key"],
        "-server-name",
        args.sni,
        "-server-url",
        f"wss://127.0.0.1:{args.port}/",
        "-mode",
        "ramp",
        "-stages",
        args.stages,
        "-hold",
        args.hold,
        "-send-interval",
        args.send_interval,
        "-broadcast-interval",
        args.broadcast_interval,
        "-ramp-workers",
        str(args.ramp_workers),
        "-out",
        str(driver_json),
    ]
    return {
        "loadtest_bin": loadtest_bin,
        "server_json": str(server_json),
        "server_txt": str(server_txt),
        "driver_json": str(driver_json),
        "driver_txt": str(driver_txt),
        "server_cmd": server_cmd,
        "driver_cmd": driver_cmd,
        "server_stdout_redirect": str(server_txt),
        "driver_stdout_redirect": str(driver_txt),
    }


def run_self_test():
    tmp = Path(tempfile.mkdtemp(prefix="wsx-mtls-sni-selftest-"))
    try:
        sni = "mtls.wsx.test"
        pki = generate_pki(tmp, sni)
        s1 = pki["sets"]["server1"]["info"]
        s2 = pki["sets"]["server2"]["info"]
        if s1["serial_normalized"] == s2["serial_normalized"]:
            raise SoakError("self-test: server1/server2 serials unexpectedly equal")
        for name in ("ca_cert", "client_cert", "client_key", "target_cert", "target_key"):
            if not Path(pki[name]).is_file():
                raise SoakError(f"self-test: missing generated file {name}")
        verify_out = run_openssl(
            [
                "verify",
                "-CAfile",
                pki["ca_cert"],
                pki["client_cert"],
                pki["sets"]["server1"]["cert"],
                pki["sets"]["server2"]["cert"],
            ]
        )
        if "OK" not in verify_out:
            raise SoakError(f"self-test: openssl verify did not report OK: {verify_out!r}")
        san_out = run_openssl(["x509", "-in", pki["sets"]["server1"]["cert"], "-noout", "-ext", "subjectAltName"])
        for expected in ("DNS:localhost", "DNS:mtls.wsx.test", "IP Address:127.0.0.1"):
            if expected not in san_out:
                raise SoakError(f"self-test: server SAN missing {expected}: {san_out!r}")
        eku_out = run_openssl(["x509", "-in", pki["client_cert"], "-noout", "-ext", "extendedKeyUsage"])
        if "TLS Web Client Authentication" not in eku_out:
            raise SoakError(f"self-test: client cert missing clientAuth EKU: {eku_out!r}")

        base_cfg = REPO_ROOT / "example" / "config.security.json"
        cfg_path = tmp / "config.json"
        cfg = generate_config(base_cfg, cfg_path, 18453, pki["target_cert"], pki["target_key"], 2, 100)
        base = json.loads(base_cfg.read_text(encoding="utf-8"))
        if set(cfg.keys()) != set(base.keys()):
            raise SoakError("self-test: generated config introduced/removed keys")
        for key in ("require_tls", "tls_reload_interval_seconds", "tls_cert_file", "tls_key_file", "max_connections"):
            if key not in cfg:
                raise SoakError(f"self-test: generated config missing {key}")
        if cfg["require_tls"] is not True or cfg["tls_reload_interval_seconds"] != 2:
            raise SoakError("self-test: generated config TLS settings mismatch")
        if cfg["max_connections"] < 100:
            raise SoakError("self-test: generated config max_connections too small")

        before = cert_info_from_pem(pki["target_cert"])["serial_normalized"]
        atomic_rotate_cert_files(
            pki["target_cert"],
            pki["target_key"],
            pki["sets"]["server2"]["cert"],
            pki["sets"]["server2"]["key"],
            1,
        )
        after = cert_info_from_pem(pki["target_cert"])["serial_normalized"]
        if after != s2["serial_normalized"] or after == before:
            raise SoakError(f"self-test: atomic rotation did not replace cert serial ({before} -> {after})")
        if parse_duration("15s", "hold") != 15.0 or parse_duration("500ms", "x") != 0.5:
            raise SoakError("self-test: parse_duration mismatch")

        print(
            f"SELFTEST OK: pki_serial=({s1['serial_normalized']},{s2['serial_normalized']},"
            f"{pki['client_info']['serial_normalized']}) config={cfg_path} rotation=ok"
        )
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def resolve_output_paths(args):
    if args.output_dir is None:
        out_dir = REPO_ROOT / "testdata" / "bench"
    else:
        p = Path(args.output_dir)
        out_dir = p if p.is_absolute() else (Path.cwd() / p)
    prefix = args.output_prefix
    paths = {
        "out_dir": out_dir,
        "server_json": out_dir / f"{prefix}-server.json",
        "server_txt": out_dir / f"{prefix}-server.txt",
        "driver_json": out_dir / f"{prefix}-driver.json",
        "driver_txt": out_dir / f"{prefix}-driver.txt",
        "rotations_json": out_dir / f"{prefix}-rotations.json",
        "config_json": out_dir / f"{prefix}-config.json",
        "sha256_txt": out_dir / f"{prefix}-sha256.txt",
    }
    args._server_json = paths["server_json"]
    args._server_txt = paths["server_txt"]
    args._driver_json = paths["driver_json"]
    args._driver_txt = paths["driver_txt"]
    return paths


def run_soak(args, stages, pki, config_path, server_duration, plan, tmp_dir, paths):
    out_dir = Path(paths["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    config_copy = Path(paths["config_json"])
    shutil.copyfile(config_path, config_copy)

    for p in (
        paths["server_json"],
        paths["server_txt"],
        paths["driver_json"],
        paths["driver_txt"],
        paths["rotations_json"],
        paths["sha256_txt"],
    ):
        try:
            Path(p).unlink()
        except FileNotFoundError:
            pass

    if args._loadtest_bin_resolved is None:
        build_cmd = [args.go_bin, "build", "-o", plan["loadtest_bin"], "./scripts/loadtest"]
        print(f"BUILD: {shlex.join(build_cmd)}")
        cp = subprocess.run(build_cmd, cwd=REPO_ROOT, text=True, capture_output=True)
        if cp.returncode != 0:
            raise SoakError(f"go build failed (rc={cp.returncode})\n{cp.stdout}\n{cp.stderr}")

    server_proc = None
    driver_proc = None
    server_log = None
    driver_log = None
    driver_rc = None
    server_rc = None
    rotation_stop = threading.Event()
    rotation_entries = []
    rotation_meta = {
        "baseline_probe": None,
        "baseline_probe_error": None,
    }
    rotation_thread = None

    def rotation_worker():
        interval = parse_duration(args.reload_interval, "--reload-interval")
        wait_after_rotate = max(float(args.tls_reload_interval_seconds) + 0.5, 1.0)
        start_delay = parse_duration(args.reload_start_delay, "--reload-start-delay")
        try:
            if rotation_stop.wait(start_delay):
                return
            try:
                rotation_meta["baseline_probe"] = probe_served_cert(
                    args.port,
                    args.sni,
                    pki["ca_cert"],
                    pki["client_cert"],
                    pki["client_key"],
                    tmp_dir,
                    timeout=args.probe_timeout,
                )
            except Exception as exc:  # noqa: BLE001 - recorded as evidence
                rotation_meta["baseline_probe_error"] = f"{type(exc).__name__}: {exc}"
                return
            previous_start = None
            previous_served_norm = rotation_meta["baseline_probe"]["serial_normalized"]
            for idx in range(args.reload_count):
                if rotation_stop.is_set():
                    break
                if previous_start is not None:
                    remain = previous_start + interval - time.monotonic()
                    if remain > 0 and rotation_stop.wait(remain):
                        break
                source_set = "server2" if idx % 2 == 0 else "server1"
                source = pki["sets"][source_set]
                started_wall = now_iso()
                started_mono = time.monotonic()
                previous_start = started_mono
                replace_ms = atomic_rotate_cert_files(
                    pki["target_cert"],
                    pki["target_key"],
                    source["cert"],
                    source["key"],
                    idx + 1,
                )
                entry = {
                    "index": idx + 1,
                    "timestamp": started_wall,
                    "elapsed_since_driver_start_s": round(started_mono - driver_start_mono, 3),
                    "source_set": source_set,
                    "expected_serial": source["info"]["serial"],
                    "expected_fingerprint_sha256": source["info"]["fingerprint_sha256"],
                    "target_cert_sha256": source["info"]["sha256"],
                    "replace_ms": round(replace_ms, 3),
                    "reload_applied": False,
                    "expected_serial_matches": False,
                    "cert_changed": False,
                    "previous_observed_serial": previous_served_norm,
                    "probe_error": None,
                    "observed_serial": None,
                    "observed_fingerprint_sha256": None,
                    "observed_subject": None,
                    "observed_tls_version": None,
                    "observed_cipher": None,
                    "reload_failure_detected": False,
                }
                interrupted = rotation_stop.wait(wait_after_rotate)
                if interrupted:
                    entry["probe_error"] = "driver finished before reload wait/probe completed"
                    rotation_entries.append(entry)
                    break
                try:
                    probe = probe_served_cert(
                        args.port,
                        args.sni,
                        pki["ca_cert"],
                        pki["client_cert"],
                        pki["client_key"],
                        tmp_dir,
                        timeout=args.probe_timeout,
                    )
                    entry["observed_serial"] = probe["serial"]
                    entry["observed_fingerprint_sha256"] = probe["fingerprint_sha256"]
                    entry["observed_subject"] = probe["subject"]
                    entry["observed_tls_version"] = probe.get("tls_version")
                    entry["observed_cipher"] = probe.get("cipher")
                    observed_norm = probe["serial_normalized"]
                    expected_match = observed_norm == source["info"]["serial_normalized"]
                    cert_changed = observed_norm != previous_served_norm
                    entry["expected_serial_matches"] = expected_match
                    entry["cert_changed"] = cert_changed
                    entry["reload_applied"] = bool(expected_match and cert_changed)
                    entry["reload_failure_detected"] = not entry["reload_applied"]
                    previous_served_norm = observed_norm
                except Exception as exc:  # noqa: BLE001 - recorded as evidence
                    entry["probe_error"] = f"{type(exc).__name__}: {exc}"
                    entry["reload_failure_detected"] = True
                rotation_entries.append(entry)
        except Exception as exc:  # noqa: BLE001 - surface as evidence/error
            rotation_entries.append(
                {
                    "index": len(rotation_entries) + 1,
                    "timestamp": now_iso(),
                    "probe_error": f"rotation worker error: {type(exc).__name__}: {exc}",
                    "reload_applied": False,
                    "reload_failure_detected": True,
                }
            )

    driver_start_mono = None
    try:
        server_log = open(paths["server_txt"], "w", encoding="utf-8")
        print(f"SERVER_CMD: {shlex.join(plan['server_cmd'])}")
        server_proc = subprocess.Popen(
            plan["server_cmd"],
            cwd=REPO_ROOT,
            stdout=server_log,
            stderr=subprocess.STDOUT,
        )
        wait_for_marker(paths["server_txt"], "SERVER_CONFIG ", server_proc, args.ready_timeout, "server")

        driver_log = open(paths["driver_txt"], "w", encoding="utf-8")
        print(f"DRIVER_CMD: {shlex.join(plan['driver_cmd'])}")
        driver_proc = subprocess.Popen(
            plan["driver_cmd"],
            cwd=REPO_ROOT,
            stdout=driver_log,
            stderr=subprocess.STDOUT,
        )
        driver_start_mono = time.monotonic()
        rotation_thread = threading.Thread(target=rotation_worker, name="mtls-cert-rotator", daemon=True)
        rotation_thread.start()

        driver_timeout = server_duration + 60.0
        try:
            driver_rc = driver_proc.wait(timeout=driver_timeout)
        except subprocess.TimeoutExpired as exc:
            driver_proc.terminate()
            try:
                driver_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                driver_proc.kill()
                driver_proc.wait(timeout=5)
            raise SoakError(f"driver did not finish within {driver_timeout:.1f}s") from exc
        rotation_stop.set()
        if rotation_thread is not None:
            rotation_thread.join(timeout=max(10.0, float(args.probe_timeout) + 5.0))
            if rotation_thread.is_alive():
                rotation_entries.append(
                    {
                        "index": len(rotation_entries) + 1,
                        "timestamp": now_iso(),
                        "probe_error": "rotation worker did not stop after driver completion",
                        "reload_applied": False,
                        "reload_failure_detected": True,
                    }
                )

        try:
            server_rc = server_proc.wait(timeout=server_duration + 30.0)
        except subprocess.TimeoutExpired as exc:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_proc.wait(timeout=5)
            raise SoakError(f"server did not finish within {server_duration + 30.0:.1f}s") from exc
    finally:
        rotation_stop.set()
        if driver_proc is not None and driver_proc.poll() is None:
            driver_proc.terminate()
            try:
                driver_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                driver_proc.kill()
                driver_proc.wait(timeout=5)
        if server_proc is not None and server_proc.poll() is None:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_proc.wait(timeout=5)
        for fh in (driver_log, server_log):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass

    rotations_path = Path(paths["rotations_json"])
    rotations = {
        "schema": "wsx-mtls-sni-reload-soak/v1",
        "generated_at": now_iso(),
        "environment": {
            "go_version": subprocess.run([args.go_bin, "version"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip(),
            "openssl_version": subprocess.run(["openssl", "version"], text=True, capture_output=True).stdout.strip(),
            "python_version": sys.version.split()[0],
            "hostname": socket.gethostname(),
        },
        "parameters": {
            "port": args.port,
            "sni": args.sni,
            "stages": stages,
            "hold": args.hold,
            "send_interval": args.send_interval,
            "broadcast_interval": args.broadcast_interval,
            "stats_interval": args.stats_interval,
            "ramp_workers": args.ramp_workers,
            "tls_reload_interval_seconds": args.tls_reload_interval_seconds,
            "reload_count": args.reload_count,
            "reload_interval": args.reload_interval,
            "reload_start_delay": args.reload_start_delay,
            "server_duration_seconds": server_duration,
            "allow_reload_not_applied": args.allow_reload_not_applied,
        },
        "pki": {
            "ca": pki["ca_info"],
            "client": pki["client_info"],
            "server1": pki["sets"]["server1"]["info"],
            "server2": pki["sets"]["server2"]["info"],
            "sni": args.sni,
            "san": ["DNS:localhost", "IP:127.0.0.1", f"DNS:{args.sni}"],
        },
        "commands": {
            "build": [args.go_bin, "build", "-o", plan["loadtest_bin"], "./scripts/loadtest"]
            if args._loadtest_bin_resolved is None
            else None,
            "server": plan["server_cmd"],
            "driver": plan["driver_cmd"],
        },
        "exit_codes": {"server": server_rc, "driver": driver_rc},
        "baseline_probe": rotation_meta["baseline_probe"],
        "baseline_probe_error": rotation_meta["baseline_probe_error"],
        "entries": rotation_entries,
        "summary": {
            "rotations_attempted": len(rotation_entries),
            "rotations_applied": sum(1 for e in rotation_entries if e.get("reload_applied") is True),
            "rotations_not_applied": sum(1 for e in rotation_entries if e.get("reload_applied") is not True),
            "probe_errors": sum(1 for e in rotation_entries if e.get("probe_error")),
        },
    }
    rotations_path.write_text(json.dumps(rotations, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    c = Checker("mtls-sni-reload")
    driver_report = None
    server_report = None
    try:
        server_report = json.loads(Path(paths["server_json"]).read_text(encoding="utf-8"))
    except FileNotFoundError:
        c.fail(f"server JSON report missing: {paths['server_json']}")
    except (OSError, json.JSONDecodeError) as exc:
        c.fail(f"cannot read/parse server JSON {paths['server_json']}: {exc}")
    try:
        driver_report = json.loads(Path(paths["driver_json"]).read_text(encoding="utf-8"))
    except FileNotFoundError:
        c.fail(f"driver JSON report missing: {paths['driver_json']}")
    except (OSError, json.JSONDecodeError) as exc:
        c.fail(f"cannot read/parse driver JSON {paths['driver_json']}: {exc}")

    if driver_report is not None:
        validate_driver_report(
            driver_report,
            server_report,
            driver_rc if driver_rc is not None else -1,
            stages,
            args.max_goroutines_peak,
            tmp_dir,
            c,
        )
    if server_report is not None:
        validate_server_report(server_report, server_rc if server_rc is not None else -1, stages, c)
    validate_rotations(rotations, args.reload_count, args.allow_reload_not_applied, c)

    evidence_files = [
        Path(paths["server_json"]),
        Path(paths["server_txt"]),
        Path(paths["driver_json"]),
        Path(paths["driver_txt"]),
        rotations_path,
        config_copy,
    ]
    hash_lines = []
    for p in sorted(evidence_files, key=lambda x: x.name):
        if p.exists():
            hash_lines.append(f"{sha256_file(p)}  {p.name}")
        else:
            c.fail(f"evidence file missing: {p}")
    sha_path = Path(paths["sha256_txt"])
    sha_path.write_text("\n".join(hash_lines) + "\n", encoding="utf-8")

    print(f"ROTATIONS: {json.dumps(rotations['summary'], ensure_ascii=False)}")
    print("SHA256:")
    for line in hash_lines:
        print(f"  {line}")
    if c.errors:
        print(
            f"SOAK_FAILED [{c.label}]: {len(c.errors)} violation(s); evidence_dir={out_dir}",
            file=sys.stderr,
        )
        return 1
    print(f"SOAK_PASSED [{c.label}]: evidence_dir={out_dir}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Generate temp mTLS/SNI PKI, run loadtest server+client soak with cert file rotation, "
        "and validate evidence. Local loopback harness only (not deployment-side signoff).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--port", type=int, default=18453, help="loopback listen port")
    parser.add_argument("--stages", default="50,100", help="comma-separated ramp stages")
    parser.add_argument("--hold", default="15s", help="ramp hold duration per stage")
    parser.add_argument("--send-interval", default="2s", help="client echo send interval")
    parser.add_argument("--broadcast-interval", default="1s", help="server broadcast interval")
    parser.add_argument("--stats-interval", default="2s", help="server snapshot interval")
    parser.add_argument("--ramp-workers", type=int, default=8, help="ramp dial/close workers")
    parser.add_argument("--reload-count", type=int, default=3, help="number of cert file rotations")
    parser.add_argument("--reload-interval", default="5s", help="interval between rotation starts")
    parser.add_argument("--reload-start-delay", default="2s", help="delay after driver start before first rotation")
    parser.add_argument(
        "--tls-reload-interval-seconds",
        type=int,
        default=2,
        help="tls_reload_interval_seconds written into temp config (1 or 2)",
    )
    parser.add_argument("--sni", default="mtls.wsx.test", help="custom SNI/DNS SAN name")
    parser.add_argument("--config", default=None, help="base config JSON (default: example/config.security.json)")
    parser.add_argument("--output-dir", default=None, help="evidence output directory (default: testdata/bench)")
    parser.add_argument(
        "--output-prefix", default="preprod-mtls-sni-reload-2026-12-29", help="evidence filename prefix"
    )
    parser.add_argument("--server-duration", default=None, help="server -server-duration (default: auto from stages/hold)")
    parser.add_argument("--max-goroutines-peak", type=int, default=2000, help="driver goroutine peak gate")
    parser.add_argument("--ready-timeout", type=float, default=20.0, help="seconds to wait for SERVER_CONFIG")
    parser.add_argument("--probe-timeout", type=float, default=5.0, help="TLS cert probe timeout seconds")
    parser.add_argument("--loadtest-bin", default="", help="prebuilt loadtest binary (default: go build into temp)")
    parser.add_argument("--go-bin", default="go", help="go binary for building loadtest")
    parser.add_argument(
        "--allow-reload-not-applied",
        action="store_true",
        help="do not fail when rotated cert is not presented (functional-only evidence; reported explicitly)",
    )
    parser.add_argument("--keep-temp", action="store_true", help="keep temp PKI/config directory")
    parser.add_argument("--dry-run", action="store_true", help="generate PKI/config and print commands without running")
    parser.add_argument("--self-test", action="store_true", help="run PKI/config/rotation self-test and exit")
    args = parser.parse_args(argv)

    if args.self_test:
        try:
            return run_self_test()
        except Exception as exc:  # noqa: BLE001
            print(f"SELFTEST_FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1

    try:
        if not (1 <= args.port <= 65535):
            raise SoakError(f"--port must be in 1..65535, got {args.port}")
        stages = []
        for token in args.stages.split(","):
            token = token.strip()
            if not token:
                continue
            stages.append(int(token))
        if not stages or any(v <= 0 for v in stages):
            raise SoakError(f"invalid --stages {args.stages!r}")
        if any(stages[i] >= stages[i + 1] for i in range(len(stages) - 1)):
            raise SoakError(f"--stages must be strictly increasing: {stages}")
        hold_s = parse_duration(args.hold, "--hold")
        if hold_s <= 0:
            raise SoakError("--hold must be positive")
        reload_interval_s = parse_duration(args.reload_interval, "--reload-interval")
        if reload_interval_s <= 0:
            raise SoakError("--reload-interval must be positive")
        if args.reload_count < 1:
            raise SoakError("--reload-count must be >= 1")
        if args.tls_reload_interval_seconds < 1 or args.tls_reload_interval_seconds > 60:
            raise SoakError("--tls-reload-interval-seconds must be in 1..60")
        if not args.sni.strip() or any(ch.isspace() for ch in args.sni):
            raise SoakError(f"invalid --sni {args.sni!r}")
        if args.max_goroutines_peak <= 0:
            raise SoakError("--max-goroutines-peak must be positive")

        base_config = Path(args.config) if args.config else (REPO_ROOT / "example" / "config.security.json")
        if not base_config.is_absolute():
            base_config = (Path.cwd() / base_config).resolve()
        if not base_config.is_file():
            raise SoakError(f"base config not found: {base_config}")
        if args.loadtest_bin:
            lb = Path(args.loadtest_bin)
            if not lb.is_absolute():
                lb = (Path.cwd() / lb).resolve()
            if lb.is_file():
                args._loadtest_bin_resolved = lb
            else:
                found = shutil.which(args.loadtest_bin)
                if not found:
                    raise SoakError(f"--loadtest-bin not found: {args.loadtest_bin}")
                args._loadtest_bin_resolved = Path(found)
        else:
            args._loadtest_bin_resolved = None

        if args.server_duration:
            server_duration = parse_duration(args.server_duration, "--server-duration")
            if server_duration <= 0:
                raise SoakError("--server-duration must be positive")
        else:
            total_hold = hold_s * len(stages)
            server_duration = math.ceil(max(total_hold + 30.0, 45.0))

        tmp_dir = Path(tempfile.mkdtemp(prefix="wsx-mtls-sni-soak-"))
        paths = resolve_output_paths(args)
        if args.dry_run:
            out_dir = Path(paths["out_dir"])
            out_dir.mkdir(parents=True, exist_ok=True)
        try:
            pki = generate_pki(tmp_dir, args.sni)
            config_path = tmp_dir / "config.json"
            generate_config(
                base_config,
                config_path,
                args.port,
                pki["target_cert"],
                pki["target_key"],
                args.tls_reload_interval_seconds,
                max(max(stages) + 50, 1000),
            )
            plan = build_plan(args, pki, config_path, server_duration, tmp_dir)
            if args.dry_run:
                print(f"DRY_RUN config={config_path}")
                print(f"DRY_RUN sni={args.sni} port={args.port} stages={args.stages} hold={args.hold}")
                print(f"DRY_RUN server_duration={server_duration:g}s")
                print(f"DRY_RUN cert_serials=server1:{pki['sets']['server1']['info']['serial']} "
                      f"server2:{pki['sets']['server2']['info']['serial']} "
                      f"client:{pki['client_info']['serial']}")
                if args._loadtest_bin_resolved is None:
                    print(
                        "DRY_RUN build: "
                        + shlex.join([args.go_bin, "build", "-o", plan["loadtest_bin"], "./scripts/loadtest"])
                    )
                print("DRY_RUN server: " + shlex.join(plan["server_cmd"]))
                print("DRY_RUN driver: " + shlex.join(plan["driver_cmd"]))
                print(
                    f"DRY_RUN rotations: count={args.reload_count} interval={args.reload_interval} "
                    f"start_delay={args.reload_start_delay} wait_after={args.tls_reload_interval_seconds + 0.5:g}s "
                    f"target_cert={pki['target_cert']}"
                )
                print(f"DRY_RUN evidence_prefix={paths['config_json'].parent / args.output_prefix}-")
                return 0
            return run_soak(args, stages, pki, config_path, server_duration, plan, tmp_dir, paths)
        finally:
            if args.keep_temp:
                print(f"TEMP_KEPT: {tmp_dir}")
            else:
                shutil.rmtree(tmp_dir, ignore_errors=True)
    except SoakError as exc:
        print(f"SOAK_ERROR: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("SOAK_ERROR: interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
