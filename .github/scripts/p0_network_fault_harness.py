#!/usr/bin/env python3
"""Repository-side generator/self-test for the P0 real-network fault harness.

This script closes the repository-side gap by emitting a deterministic external
shell plan for the remaining P0 gap ("real pcap / real network packet loss,
reorder, retransmit"). It is a command generator and pure self-test only:

  * It NEVER runs tc, tcpdump/dumpcap, loadtest, iptables or any host/network
    mutation itself.
  * It NEVER defaults to privileged or host-modifying behavior.
  * --dry-run (and the default mode when no mode flag is given) prints the plan.
  * --execute is deliberately refused: real execution is external and must be
    performed by an operator on an isolated Linux host with root or
    CAP_NET_ADMIN/CAP_NET_RAW, tc/netem, tcpdump/dumpcap and the Go toolchain.
  * It does not claim PASS and emits no measurements; any resulting artifacts
    remain external-run evidence requiring review/sign-off.

Status of the generated plan: PLAN ONLY / NOT EXECUTED.

Usage:
  python3 .github/scripts/p0_network_fault_harness.py --self-test
  python3 .github/scripts/p0_network_fault_harness.py --dry-run \
      --interface eth0 --server-url ws://127.0.0.1:18165/ \
      --output-dir /tmp/p0-netfault
  python3 .github/scripts/p0_network_fault_harness.py --dry-run \
      --interface eth0 --server-url ws://127.0.0.1:18165/ \
      --output-dir /tmp/p0-netfault --format json
  python3 .github/scripts/p0_network_fault_harness.py --execute ...  # refused

The generated plan covers:
  1. environment/baseline manifest capture via p0_baseline_manifest.py;
  2. optional pcap capture (tcpdump or dumpcap) with PID/stop handling;
  3. deterministic tc netem profiles (loss/reorder/duplicate/delay/mixed) with
     explicit `tc qdisc del dev <iface> root` cleanup and an EXIT/INT/TERM trap;
  4. loadtest server/client commands (server-duration 0, explicit SIGINT stop,
     explicit rc capture) plus check_loadtest.py validation commands;
  5. artifact checksum commands and pcap split/retention notes.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import re
import shlex
import sys
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

BOUNDARY_TEXT = (
    "PLAN ONLY / NOT EXECUTED: this generator never runs tc, tcpdump/dumpcap, "
    "loadtest or any privileged network change. Real execution is external on "
    "Linux with root or CAP_NET_ADMIN/CAP_NET_RAW, tc/netem, tcpdump/dumpcap "
    "and the Go toolchain; this script does not claim PASS and is not external "
    "review/sign-off evidence."
)

FAULT_PROFILES: Tuple[Tuple[str, str], ...] = (
    ("loss", "loss 1%"),
    ("reorder", "reorder 25% 50%"),
    ("duplicate", "duplicate 1%"),
    ("delay", "delay 5ms distribution normal"),
    (
        "mixed",
        "loss 1% reorder 25% 50% duplicate 1% delay 5ms distribution normal",
    ),
)
PROFILE_MAP = dict(FAULT_PROFILES)

CAPTURE_TOOLS = ("tcpdump", "dumpcap", "none")

# No whitespace or control characters in any input value.
CONTROL_OR_WHITESPACE_RE = re.compile(r"[\s\x00-\x1f\x7f]")
INTERFACE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,15}$")
OUTPUT_DIR_RE = re.compile(r"^[A-Za-z0-9_./+-]+$")
DURATION_RE = re.compile(r"^[0-9]+(ms|s|m)$")

# Patterns that must never appear in the generated plan.
FORBIDDEN_PATTERNS = (
    "rm -rf",
    "rm -fr",
    "rm -r ",
    "mkfs",
    "iptables -F",
    "iptables --flush",
    "nft flush",
    "dd if=",
    "shred ",
    ":(){",
)


class ValidationError(ValueError):
    """Invalid operator-supplied plan input."""


def _validate_no_whitespace_or_control(name: str, value: str) -> None:
    if not isinstance(value, str) or value == "":
        raise ValidationError(f"{name} must be a non-empty string")
    if CONTROL_OR_WHITESPACE_RE.search(value):
        raise ValidationError(
            f"{name} must not contain whitespace or control characters"
        )


def validate_interface(value: str) -> str:
    _validate_no_whitespace_or_control("interface", value)
    if not INTERFACE_RE.fullmatch(value) or value.startswith("-"):
        raise ValidationError(
            "interface must match [A-Za-z0-9_.:-]{1,15} and not start with '-'"
        )
    return value


def validate_server_url(value: str) -> Tuple[str, str]:
    _validate_no_whitespace_or_control("server-url", value)
    try:
        parsed = urlsplit(value)
    except ValueError as exc:
        raise ValidationError(f"server-url is not a valid URL: {exc}") from exc
    if parsed.scheme not in ("ws", "wss"):
        raise ValidationError("server-url must use ws:// or wss://")
    if not parsed.hostname:
        raise ValidationError("server-url must include a host")
    if parsed.username or parsed.password or "@" in parsed.netloc:
        raise ValidationError("server-url must not embed credentials/userinfo")
    if parsed.query or parsed.fragment:
        raise ValidationError("server-url must not include query or fragment")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValidationError(f"server-url has invalid port: {exc}") from exc
    if port is None or not (1 <= port <= 65535):
        raise ValidationError("server-url must include an explicit port in 1..65535")
    host = parsed.hostname
    host_part = f"[{host}]" if ":" in host else host
    listen = f"{host_part}:{port}"
    return value, listen


def validate_output_dir(value: str) -> str:
    _validate_no_whitespace_or_control("output-dir", value)
    if ".." in value.split("/"):
        raise ValidationError("output-dir must not contain '..' path components")
    if not OUTPUT_DIR_RE.fullmatch(value):
        raise ValidationError(
            "output-dir must contain only [A-Za-z0-9_./+-] and no whitespace"
        )
    return value


def validate_source_ips(value: str) -> str:
    if value == "":
        return ""
    _validate_no_whitespace_or_control("source-ips", value)
    tokens = value.split(",")
    normalized: List[str] = []
    for token in tokens:
        if token == "":
            raise ValidationError("source-ips contains an empty entry")
        try:
            normalized.append(str(ipaddress.ip_address(token)))
        except ValueError as exc:
            raise ValidationError(f"source-ips entry is not an IP address: {token!r}") from exc
    return ",".join(normalized)


def validate_duration(name: str, value: str) -> str:
    _validate_no_whitespace_or_control(name, value)
    if not DURATION_RE.fullmatch(value):
        raise ValidationError(f"{name} must look like 10s, 500ms or 2m")
    return value


def validate_positive_int(name: str, value: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValidationError(f"{name} must be a positive integer")
    return value


def validate_inputs(args: argparse.Namespace) -> Dict[str, object]:
    interface = validate_interface(args.interface)
    server_url, listen = validate_server_url(args.server_url)
    output_dir = validate_output_dir(args.output_dir)
    source_ips = validate_source_ips(args.source_ips)
    if args.listen:
        _validate_no_whitespace_or_control("listen", args.listen)
    if args.netem_profile not in ("all",) + tuple(name for name, _ in FAULT_PROFILES):
        raise ValidationError(f"unknown netem profile: {args.netem_profile}")
    if args.capture_tool not in CAPTURE_TOOLS:
        raise ValidationError(f"unknown capture tool: {args.capture_tool}")
    if args.profile not in ("performance", "security"):
        raise ValidationError("profile must be performance or security")
    client_duration = validate_duration("client-duration", args.client_duration)
    max_goroutines_peak = validate_positive_int(
        "max-goroutines-peak", args.max_goroutines_peak
    )
    if args.netem_profile == "all":
        selected_profiles = [name for name, _ in FAULT_PROFILES]
    else:
        selected_profiles = [args.netem_profile]
    return {
        "interface": interface,
        "server_url": server_url,
        "listen": args.listen or listen,
        "output_dir": output_dir,
        "source_ips": source_ips,
        "profile": args.profile,
        "security": args.profile == "security",
        "capture_tool": args.capture_tool,
        "netem_profiles": selected_profiles,
        "client_duration": client_duration,
        "max_goroutines_peak": max_goroutines_peak,
        "clients": validate_positive_int("clients", args.clients),
        "rate": validate_positive_int("rate", args.rate),
    }


def q(value: str) -> str:
    return shlex.quote(value)


def config_file_for(profile: str) -> str:
    if profile == "security":
        return "example/config.security.json"
    return "example/config.performance.json"


def tls_args_for(profile: str) -> List[str]:
    if profile != "security":
        return []
    return ['-cert "$OUTPUT_DIR/tls-cert.pem"', '-key "$OUTPUT_DIR/tls-key.pem"']


def build_plan(cfg: Dict[str, object]) -> Dict[str, object]:
    interface = str(cfg["interface"])
    server_url = str(cfg["server_url"])
    listen = str(cfg["listen"])
    output_dir = str(cfg["output_dir"])
    source_ips = str(cfg["source_ips"])
    profile = str(cfg["profile"])
    capture_tool = str(cfg["capture_tool"])
    netem_profiles = list(cfg["netem_profiles"])  # type: ignore[arg-type]
    client_duration = str(cfg["client_duration"])
    max_goroutines_peak = int(cfg["max_goroutines_peak"])  # type: ignore[arg-type]
    clients = int(cfg["clients"])
    rate = int(cfg["rate"])
    iface_q = q(interface)
    config_q = q(config_file_for(profile))
    tls_args = tls_args_for(profile)
    tls_suffix = (" " + " ".join(tls_args)) if tls_args else ""

    sections: List[Dict[str, object]] = []

    preamble = [
        "#!/usr/bin/env bash",
        "# ============================================================================",
        "# P0 NETWORK FAULT HARNESS PLAN - GENERATED, NOT EXECUTED",
        "# STATUS: PLAN ONLY / NOT EXECUTED. This plan was emitted by",
        "#   .github/scripts/p0_network_fault_harness.py (dry-run).",
        "# This generator never runs tc/tcpdump/dumpcap/loadtest and never modifies",
        "# host networking. Real execution is external and requires Linux + root or",
        "# CAP_NET_ADMIN/CAP_NET_RAW + tc/netem + tcpdump/dumpcap + Go toolchain.",
        "# Use only on an isolated external test host/network namespace.",
        "# This script does not claim PASS; results still need external review/sign-off.",
        "# Operator-supplied values below are placeholders and are shell-quoted.",
        "# No secrets, credentials or real hostnames are embedded by the generator.",
        "# ============================================================================",
        "set -u",
        f"OUTPUT_DIR={q(output_dir)}",
        'PCAP_PID=""',
        'SERVER_PID=""',
        "# Always clean up qdisc/background processes on exit or interruption.",
        "cleanup_network_fault_harness() {",
        f"  tc qdisc del dev {iface_q} root 2>/dev/null || true",
        '  if [ -n "${SERVER_PID}" ]; then',
        '    kill -INT "${SERVER_PID}" 2>/dev/null || true',
        '    wait "${SERVER_PID}" 2>/dev/null || true',
        '    SERVER_PID=""',
        "  fi",
        '  if [ -n "${PCAP_PID}" ]; then',
        '    kill -INT "${PCAP_PID}" 2>/dev/null || true',
        '    wait "${PCAP_PID}" 2>/dev/null || true',
        '    PCAP_PID=""',
        "  fi",
        "}",
        "trap cleanup_network_fault_harness EXIT INT TERM",
        'mkdir -p -- "$OUTPUT_DIR"',
    ]
    sections.append({"title": "Preamble and guaranteed cleanup", "commands": preamble})

    manifest_cmds = [
        "# Capture baseline environment/manifest before running the external harness.",
        'python3 .github/scripts/p0_baseline_manifest.py --output "$OUTPUT_DIR/baseline_manifest.json"',
        'MANIFEST_RC=$?',
        'printf \'manifest_rc=%s\\n\' "$MANIFEST_RC" > "$OUTPUT_DIR/manifest_rc.txt"',
        "# Build the loadtest binary once for deterministic server/client runs.",
        'go build -o "$OUTPUT_DIR/loadtest" ./scripts/loadtest',
        "BUILD_RC=$?",
        'printf \'build_rc=%s\\n\' "$BUILD_RC" > "$OUTPUT_DIR/build_rc.txt"',
        'if [ "$BUILD_RC" -ne 0 ]; then exit "$BUILD_RC"; fi',
    ]
    sections.append({"title": "Environment manifest and loadtest build", "commands": manifest_cmds})

    if capture_tool != "none":
        capture_cmds = [
            "# Optional pcap capture (requires root/CAP_NET_RAW). Start in background,",
            "# record the PID, and stop explicitly with SIGINT below after the profiles.",
            'mkdir -p -- "$OUTPUT_DIR/pcap"',
        ]
        if capture_tool == "tcpdump":
            pcap_cmd = (
                f"tcpdump -i {iface_q} -s 0 -w "
                '"$OUTPUT_DIR/pcap/p0_netfault.pcap"'
            )
        else:
            pcap_cmd = (
                f"dumpcap -i {iface_q} -s 0 -w "
                '"$OUTPUT_DIR/pcap/p0_netfault.pcap"'
            )
        capture_cmds.extend(
            [
                f"{pcap_cmd} > \"$OUTPUT_DIR/pcap_capture.log\" 2>&1 &",
                "PCAP_PID=$!",
                'printf \'pcap_pid=%s\\n\' "$PCAP_PID" | tee "$OUTPUT_DIR/pcap_pid.txt"',
            ]
        )
        sections.append({"title": f"Optional pcap capture ({capture_tool})", "commands": capture_cmds})

    for profile_name in netem_profiles:
        netem = PROFILE_MAP[profile_name]
        cmds: List[str] = [
            f"# Deterministic netem fault profile: {profile_name}",
            "# Requires root/CAP_NET_ADMIN; mutates only the external harness interface.",
            f"tc qdisc replace dev {iface_q} root netem {netem}",
            f"tc qdisc show dev {iface_q}",
            f"# Start loadtest server (server-duration 0: run until explicit SIGINT).",
            f'"$OUTPUT_DIR/loadtest" -profile {q(profile)} -config {config_q} '
            f"-role server -listen {q(listen)}{tls_suffix} "
            f'-server-duration 0 -stats-interval 1s -broadcast-interval 1s '
            f'-out "$OUTPUT_DIR/server_{profile_name}.json" '
            f'> "$OUTPUT_DIR/server_{profile_name}.log" 2>&1 &',
            "SERVER_PID=$!",
            f"printf 'server_pid_%s=%s\\n' \"$SERVER_PID\" > \"$OUTPUT_DIR/server_pid_{profile_name}.txt\"",
            "# Allow the server listener to bind before starting the client driver.",
            "sleep 1",
            f'"$OUTPUT_DIR/loadtest" -profile {q(profile)} -config {config_q} '
            f"-role client -server-url {q(server_url)}{tls_suffix} "
            f"-mode load -clients {clients} -duration {q(client_duration)} "
            f"-rate {rate}"
            + (f" -source-ips {q(source_ips)}" if source_ips else "")
            + f' -out "$OUTPUT_DIR/client_{profile_name}.json"'
            f' > "$OUTPUT_DIR/client_{profile_name}.log" 2>&1',
            "CLIENT_RC=$?",
            f"printf 'client_rc=%s\\n' \"$CLIENT_RC\" | tee \"$OUTPUT_DIR/client_rc_{profile_name}.txt\"",
            "# Explicit graceful server stop via SIGINT and return-code capture.",
            'if [ -n "${SERVER_PID}" ]; then',
            '  kill -INT "${SERVER_PID}"',
            '  wait "${SERVER_PID}"',
            "  SERVER_RC=$?",
            '  SERVER_PID=""',
            "else",
            "  SERVER_RC=1",
            "fi",
            f"printf 'server_rc=%s\\n' \"$SERVER_RC\" | tee \"$OUTPUT_DIR/server_rc_{profile_name}.txt\"",
            "# Validate emitted JSON reports against existing check_loadtest.py thresholds.",
            f'python3 .github/scripts/check_loadtest.py --role server '
            f'--report "$OUTPUT_DIR/server_{profile_name}.json" --rc "$SERVER_RC" '
            f"--label server_{profile_name} --max-goroutines-peak {max_goroutines_peak}",
            f'python3 .github/scripts/check_loadtest.py --role client --kind load '
            f'--report "$OUTPUT_DIR/client_{profile_name}.json" --rc "$CLIENT_RC" '
            f"--label client_{profile_name} --max-goroutines-peak {max_goroutines_peak}",
            f"# Explicit netem cleanup for profile {profile_name} (must always run).",
            f"tc qdisc del dev {iface_q} root 2>/dev/null || true",
        ]
        sections.append(
            {"title": f"Fault profile: {profile_name}", "commands": cmds}
        )

    if capture_tool != "none":
        stop_cmds = [
            "# Stop pcap capture explicitly and capture wait return code.",
            'if [ -n "${PCAP_PID}" ]; then',
            '  kill -INT "${PCAP_PID}"',
            '  wait "${PCAP_PID}"',
            "  PCAP_RC=$?",
            '  PCAP_PID=""',
            "else",
            "  PCAP_RC=1",
            "fi",
            'printf \'pcap_rc=%s\\n\' "$PCAP_RC" | tee "$OUTPUT_DIR/pcap_rc.txt"',
        ]
        sections.append({"title": "Stop optional pcap capture", "commands": stop_cmds})

    checksum_inputs = ['"$OUTPUT_DIR/baseline_manifest.json"', '"$OUTPUT_DIR/manifest_rc.txt"', '"$OUTPUT_DIR/build_rc.txt"']
    for profile_name in netem_profiles:
        checksum_inputs.extend(
            [
                f'"$OUTPUT_DIR/server_{profile_name}.json"',
                f'"$OUTPUT_DIR/client_{profile_name}.json"',
                f'"$OUTPUT_DIR/server_rc_{profile_name}.txt"',
                f'"$OUTPUT_DIR/client_rc_{profile_name}.txt"',
            ]
        )
    if capture_tool != "none":
        checksum_inputs.extend(
            [
                '"$OUTPUT_DIR/pcap/p0_netfault.pcap"',
                '"$OUTPUT_DIR/pcap_rc.txt"',
            ]
        )
    checksum_cmds = [
        "# Artifact checksums: archive with baseline manifest and pcap.",
        "sha256sum -- " + " ".join(checksum_inputs) + ' > "$OUTPUT_DIR/checksums.sha256"',
        'printf \'checksums_sha256=%s\\n\' "$OUTPUT_DIR/checksums.sha256"',
        "# pcap split/retention notes:",
        "# - Split/rotate captures out-of-band, e.g. capture-side tcpdump -C/-G/-W",
        "#   options or editcap post-processing; never modify the raw capture in place.",
        "# - Retain raw pcap, checksums.sha256 and baseline_manifest.json together",
        "#   until the external retention/review decision is recorded.",
        "# - This harness intentionally emits no deletion commands and never deletes pcap files.",
        "# - Do not paste secrets/credentials/hostnames into artifact paths or logs.",
    ]
    sections.append({"title": "Artifact checksums and pcap retention notes", "commands": checksum_cmds})

    final_cleanup = [
        "# Final explicit netem cleanup (also guaranteed by EXIT/INT/TERM trap).",
        f"tc qdisc del dev {iface_q} root 2>/dev/null || true",
        "# STATUS: NOT EXECUTED BY GENERATOR; no PASS claim. See baseline manifest and",
        "# check_loadtest.py outputs from the external run for actual evidence.",
    ]
    sections.append({"title": "Final cleanup and status", "commands": final_cleanup})

    return {
        "tool": "p0_network_fault_harness",
        "status": "NOT_EXECUTED",
        "boundary": BOUNDARY_TEXT,
        "dry_run": True,
        "executes_host_commands": False,
        "inputs": {
            "interface": interface,
            "server_url": server_url,
            "listen": listen,
            "output_dir": output_dir,
            "source_ips": source_ips,
            "profile": profile,
            "capture_tool": capture_tool,
            "netem_profiles": netem_profiles,
            "client_duration": client_duration,
            "clients": clients,
            "rate": rate,
            "max_goroutines_peak": max_goroutines_peak,
        },
        "netem_profiles": [
            {"name": name, "expression": PROFILE_MAP[name]} for name in netem_profiles
        ],
        "required_capabilities": [
            "Linux host or network namespace",
            "root or CAP_NET_ADMIN (tc netem)",
            "root or CAP_NET_RAW (tcpdump/dumpcap)",
            "Go toolchain for scripts/loadtest",
            "Python 3 for manifest and check_loadtest",
        ],
        "sections": sections,
    }


def render_shell(plan: Dict[str, object]) -> str:
    lines: List[str] = []
    for section in plan["sections"]:  # type: ignore[union-attr]
        title = str(section["title"])
        lines.append(f"# ---- {title} ----")
        lines.extend(str(cmd) for cmd in section["commands"])  # type: ignore[union-attr]
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def check_plan_invariants(
    plan: Dict[str, object], shell_text: str, capture_tool: str = "tcpdump"
) -> None:
    assert plan["status"] == "NOT_EXECUTED"
    assert plan["executes_host_commands"] is False
    assert "NOT EXECUTED" in str(plan["boundary"])
    assert "tc qdisc del dev " in shell_text
    assert " root 2>/dev/null || true" in shell_text
    assert "tc qdisc replace dev " in shell_text
    assert "netem loss 1%" in shell_text
    assert "netem reorder 25% 50%" in shell_text
    assert "netem duplicate 1%" in shell_text
    assert "netem delay 5ms distribution normal" in shell_text
    assert "server-duration 0" in shell_text
    assert "kill -INT" in shell_text
    assert "CLIENT_RC=$?" in shell_text
    assert "SERVER_RC=$?" in shell_text
    assert "p0_baseline_manifest.py --output" in shell_text
    assert "check_loadtest.py --role server" in shell_text
    assert "check_loadtest.py --role client" in shell_text
    assert "sha256sum -- " in shell_text
    if capture_tool != "none":
        assert f"{capture_tool} -i " in shell_text
        assert "-s 0 -w " in shell_text
        assert "PCAP_PID=$!" in shell_text
    assert "cleanup_network_fault_harness" in shell_text
    assert "trap cleanup_network_fault_harness EXIT INT TERM" in shell_text
    for pattern in FORBIDDEN_PATTERNS:
        assert pattern not in shell_text, f"forbidden pattern in plan: {pattern!r}"


def self_test() -> None:
    # Pure validation checks.
    assert q("plain") == "plain"
    assert q("a b") == "'a b'"
    assert q("ws://127.0.0.1:18165/") == "ws://127.0.0.1:18165/"
    assert validate_interface("lo") == "lo"
    assert validate_interface("eth0") == "eth0"
    for bad in ("", "eth 0", "eth0\n", "-eth0", "a" * 16, "eth/0", "eth;rm"):
        try:
            validate_interface(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"interface should be rejected: {bad!r}")
    assert validate_server_url("ws://127.0.0.1:18165/") == (
        "ws://127.0.0.1:18165/",
        "127.0.0.1:18165",
    )
    assert validate_server_url("wss://[::1]:18165/")[1] == "[::1]:18165"
    for bad in (
        "",
        "http://127.0.0.1:18165/",
        "ws://127.0.0.1/",
        "ws://user:pass@127.0.0.1:18165/",
        "ws://127.0.0.1:18165/?token=x",
        "ws://127.0.0.1:18165/ bad",
    ):
        try:
            validate_server_url(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"server-url should be rejected: {bad!r}")
    assert validate_output_dir("/tmp/p0-netfault") == "/tmp/p0-netfault"
    for bad in ("", "/tmp/a b", "/tmp/../etc", "/tmp/a;b", "/tmp/a\n"):
        try:
            validate_output_dir(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"output-dir should be rejected: {bad!r}")
    assert validate_source_ips("127.0.0.1,127.0.0.2") == "127.0.0.1,127.0.0.2"
    assert validate_source_ips("::1") == "::1"
    for bad in ("127.0.0.1,bad", "127.0.0.1,", " 127.0.0.1", "127.0.0.1\n"):
        try:
            validate_source_ips(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"source-ips should be rejected: {bad!r}")
    assert validate_duration("client-duration", "10s") == "10s"
    assert validate_duration("client-duration", "500ms") == "500ms"
    for bad in ("", "10", "10 s", "1h;rm"):
        try:
            validate_duration("client-duration", bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"duration should be rejected: {bad!r}")

    # Pure plan formatting for all profiles and capture tools.
    for capture_tool in CAPTURE_TOOLS:
        plan = build_plan(
            {
                "interface": "lo",
                "server_url": "ws://127.0.0.1:18165/",
                "listen": "127.0.0.1:18165",
                "output_dir": "/tmp/p0-netfault-selftest",
                "source_ips": "127.0.0.1,127.0.0.2",
                "profile": "performance",
                "capture_tool": capture_tool,
                "netem_profiles": [name for name, _ in FAULT_PROFILES],
                "client_duration": "10s",
                "max_goroutines_peak": 300000,
                "clients": 16,
                "rate": 10000,
            }
        )
        shell_text = render_shell(plan)
        check_plan_invariants(plan, shell_text, capture_tool)
        # Every fault profile section must contain an explicit qdisc cleanup.
        profile_sections = [
            s for s in plan["sections"] if str(s["title"]).startswith("Fault profile:")
        ]
        assert len(profile_sections) == len(FAULT_PROFILES)
        for section in profile_sections:
            joined = "\n".join(str(x) for x in section["commands"])
            assert "tc qdisc del dev " in joined
            assert " root" in joined
        if capture_tool == "none":
            assert "tcpdump -i " not in shell_text
            assert "dumpcap -i " not in shell_text
            assert "PCAP_PID=$!" not in shell_text
        else:
            assert f"{capture_tool} -i " in shell_text
        # Determinism: same inputs produce byte-identical shell and JSON plans.
        plan2 = build_plan(
            {
                "interface": "lo",
                "server_url": "ws://127.0.0.1:18165/",
                "listen": "127.0.0.1:18165",
                "output_dir": "/tmp/p0-netfault-selftest",
                "source_ips": "127.0.0.1,127.0.0.2",
                "profile": "performance",
                "capture_tool": capture_tool,
                "netem_profiles": [name for name, _ in FAULT_PROFILES],
                "client_duration": "10s",
                "max_goroutines_peak": 300000,
                "clients": 16,
                "rate": 10000,
            }
        )
        assert render_shell(plan2) == shell_text
        encoded1 = json.dumps(plan, indent=2, sort_keys=True, ensure_ascii=False)
        encoded2 = json.dumps(plan2, indent=2, sort_keys=True, ensure_ascii=False)
        assert encoded1 == encoded2

    # JSON plan is parseable and contains the boundary/status.
    plan = build_plan(
        {
            "interface": "lo",
            "server_url": "ws://127.0.0.1:18165/",
            "listen": "127.0.0.1:18165",
            "output_dir": "/tmp/p0-netfault",
            "source_ips": "127.0.0.1",
            "profile": "performance",
            "capture_tool": "tcpdump",
            "netem_profiles": ["mixed"],
            "client_duration": "10s",
            "max_goroutines_peak": 300000,
            "clients": 16,
            "rate": 10000,
        }
    )
    decoded = json.loads(json.dumps(plan, sort_keys=True))
    assert decoded["status"] == "NOT_EXECUTED"
    assert decoded["executes_host_commands"] is False
    mixed_shell = render_shell(plan)
    assert "netem loss 1% reorder 25% 50% duplicate 1% delay 5ms distribution normal" in mixed_shell
    check_plan_invariants(
        plan,
        render_shell(
            build_plan(
                {
                    "interface": "lo",
                    "server_url": "ws://127.0.0.1:18165/",
                    "listen": "127.0.0.1:18165",
                    "output_dir": "/tmp/p0-netfault",
                    "source_ips": "127.0.0.1",
                    "profile": "performance",
                    "capture_tool": "tcpdump",
                    "netem_profiles": [name for name, _ in FAULT_PROFILES],
                    "client_duration": "10s",
                    "max_goroutines_peak": 300000,
                    "clients": 16,
                    "rate": 10000,
                }
            )
        ),
    )
    print("P0-NETWORK-FAULT-HARNESS SELF-TEST OK (plan only / NOT EXECUTED; no host changes)")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Generate a deterministic external P0 network-fault harness plan "
            "(never executes host network changes itself)"
        )
    )
    parser.add_argument("--self-test", action="store_true", help="run built-in pure checks and exit")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print plan only (default safe mode if --execute is omitted)",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help=(
            "refused: this generator never executes privileged network changes; "
            "real execution is external"
        ),
    )
    parser.add_argument("--format", choices=("shell", "json"), default="shell", help="plan output format")
    parser.add_argument("--interface", default="", help="Linux interface placeholder (required for plan)")
    parser.add_argument("--server-url", default="", help="ws:// or wss:// placeholder URL (required for plan)")
    parser.add_argument(
        "--output-dir",
        default="",
        help="artifact output directory placeholder (required for plan)",
    )
    parser.add_argument(
        "--source-ips",
        default="127.0.0.1",
        help="comma-separated loadtest source IP placeholder(s); empty to omit flag",
    )
    parser.add_argument("--listen", default="", help="optional server listen override; default derived from server-url")
    parser.add_argument("--profile", choices=("performance", "security"), default="performance")
    parser.add_argument(
        "--capture-tool",
        choices=CAPTURE_TOOLS,
        default="tcpdump",
        help="optional pcap capture tool (default tcpdump; none disables capture section)",
    )
    parser.add_argument(
        "--netem-profile",
        choices=("all",) + tuple(name for name, _ in FAULT_PROFILES),
        default="all",
        help="deterministic fault profile(s) to emit (default all)",
    )
    parser.add_argument("--client-duration", default="10s", help="loadtest client duration (e.g. 10s)")
    parser.add_argument("--clients", type=int, default=16, help="loadtest client count")
    parser.add_argument("--rate", type=int, default=10000, help="loadtest target message rate")
    parser.add_argument(
        "--max-goroutines-peak",
        type=int,
        default=300000,
        help="max-goroutines-peak passed to check_loadtest.py",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    if args.execute:
        print(
            "ERROR: --execute is intentionally refused. This generator never modifies "
            "host networking or runs tc/tcpdump/loadtest itself. Generate a plan with "
            "--dry-run and execute it externally on an isolated Linux host with root or "
            "CAP_NET_ADMIN/CAP_NET_RAW. STATUS: NOT EXECUTED.",
            file=sys.stderr,
        )
        return 2
    missing = []
    if not args.interface:
        missing.append("--interface")
    if not args.server_url:
        missing.append("--server-url")
    if not args.output_dir:
        missing.append("--output-dir")
    if missing:
        print(
            "ERROR: missing required plan arguments: " + ", ".join(missing),
            file=sys.stderr,
        )
        return 2
    try:
        cfg = validate_inputs(args)
    except ValidationError as exc:
        print(f"ERROR: invalid input: {exc}", file=sys.stderr)
        return 2
    plan = build_plan(cfg)
    if args.format == "json":
        print(json.dumps(plan, indent=2, sort_keys=True, ensure_ascii=False))
    else:
        sys.stdout.write(render_shell(plan))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
