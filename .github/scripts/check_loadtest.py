#!/usr/bin/env python3
"""Validate scripts/loadtest JSON reports for the nightly smoke gate.

The script consumes the structured JSON emitted by `scripts/loadtest -out *.json`
(no external dependencies beyond the Python 3 standard library) and fails with
explicit `ERROR:` lines when exit codes, error counters, completeness,
ServerStats or resource bounds are violated.

It only reads documented JSON fields from main.go:
  load:   load.{clients,connected,auth_ok,auth_errors,connect_errors,...}
          load.resources.*, load.server_stats.*
  ramp:   stages[].{target,connected,auth_ok,auth_errors,...},
          stages[].resources.*, stages[].server_stats.*, final.*
  ramp cleanup (optional, enabled by flags):
          final.{goroutines_base,goroutines_after,fds} rollback checks and
          final.server_clients/server_spaces zero checks.

For driver-only reports (`loadtest -role client`, which omit `server_stats`),
pass `--role client` to explicitly skip server_stats and server-side cleanup
fields while keeping all driver-side checks strict. The report must declare
`role=client`. Without `--role`, all reports use the original strict checks.

For server-only reports (`loadtest -role server`, which emit a top-level
`server` object and omit driver `load`/`stages`/`final`), pass
`--role server`. In that mode the checker requires `report.role=server` and
validates the `server` section instead of driver load/stages: stop outcome,
server-side error counters, `server_stats` cleanup/shadow/writer-pool fields
and server resources (goroutine peak/rollback, RSS, FD rollback, alloc).
`--kind` is not required for server-only reports.
"""

import argparse
import json
import sys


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
        return cond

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
            return
        self.require(
            isinstance(val, (int, float)) and val == 0,
            f"{desc or path} must be 0, got {val!r} (field {path})",
        )
        return val

    def require_stop_err_ok(self, obj, path):
        val = self.get(obj, path)
        if val is None:
            return
        text = str(val).strip()
        self.require(
            text in ("", "nil", "<nil>", "null"),
            f"stop error must be nil, got {val!r} (field {path})",
        )

    def pct(self, recv, expected):
        if not expected:
            return 100.0
        v = recv * 100.0 / expected
        return 100.0 if v > 100.0 else v

    def check_completeness(self, obj, recv_path, expected_path, label, min_pct):
        recv = self.get(obj, recv_path)
        expected = self.get(obj, expected_path)
        if recv is None or expected is None:
            return
        if expected == 0:
            self.fail(f"{label} expected count is 0 (field {expected_path}); gate cannot verify delivery")
            return
        value = self.pct(recv, expected)
        self.require(
            value >= min_pct,
            f"{label} completeness {value:.4f}% < {min_pct}% "
            f"({recv_path}={recv}, {expected_path}={expected})",
        )

    def check_server_stats(self, obj, base, prefix=""):
        tag = f"{prefix} " if prefix else ""
        self.require_zero(obj, f"{base}.SpaceBroadcastQueueFull", f"{tag}broadcast queue full")
        self.require_zero(obj, f"{base}.SpaceBroadcastFailed", f"{tag}broadcast queue failed")
        self.require_zero(
            obj, f"{base}.SpaceManagerShadowMismatches", f"{tag}space manager shadow mismatches"
        )
        self.require_zero(
            obj, f"{base}.HeartbeatShadowMismatches", f"{tag}heartbeat shadow mismatches"
        )
        self.require_zero(obj, f"{base}.BudgetAnomalies", f"{tag}budget anomalies")
        self.require_zero(obj, f"{base}.ForceSettledEntries", f"{tag}force settled entries")

    def check_goroutines(self, obj, path, max_peak):
        val = self.get(obj, path)
        if val is None:
            return
        self.require(
            isinstance(val, (int, float)) and val > 0,
            f"goroutine peak metric invalid: {val!r} (field {path})",
        )
        if isinstance(val, (int, float)) and val > 0:
            self.require(
                val <= max_peak,
                f"goroutine peak {val} > {max_peak} (field {path})",
            )

    def check_rss(self, obj, path, max_peak_kb, required):
        val = self.get(obj, path)
        if val is None:
            return
        if val == 0 and not required:
            return
        self.require(
            isinstance(val, (int, float)) and val > 0,
            f"RSS peak metric missing/zero: {val!r} (field {path})",
        )
        if isinstance(val, (int, float)) and val > 0:
            self.require(
                val <= max_peak_kb,
                f"RSS peak {val} KB > {max_peak_kb} KB (field {path})",
            )


def check_common(c, report, rc):
    c.require(rc == 0, f"loadtest exit code {rc} != 0")


def is_client_only(args):
    return getattr(args, "role", None) == "client"


def is_server_only(args):
    return getattr(args, "role", None) == "server"


def check_load(c, report, args):
    load = c.get(report, "load")
    if load is None:
        return
    c.require(report.get("mode") == "load", f"report mode {report.get('mode')!r} != 'load'")
    clients = c.get(load, "clients")
    connected = c.get(load, "connected")
    auth_ok = c.get(load, "auth_ok")
    if clients is not None and connected is not None:
        c.require(connected == clients, f"connected {connected} != clients {clients}")
    if connected is not None and auth_ok is not None:
        c.require(auth_ok >= connected, f"auth_ok {auth_ok} < connected {connected}")
    c.require_zero(load, "connect_errors")
    c.require_zero(load, "auth_errors")
    c.require_zero(load, "send_errors")
    c.require_zero(load, "recv_errors")
    c.require_zero(load, "broadcast_errors")
    c.require_zero(load, "callback_errors")
    c.require_zero(load, "server_echo_errors")
    c.require_stop_err_ok(load, "stop_err")

    completeness = c.get(load, "completeness_pct")
    if completeness is not None:
        c.require(
            completeness >= args.min_completeness,
            f"overall completeness {completeness:.4f}% < {args.min_completeness}%",
        )
    c.check_completeness(load, "echo_recv", "echo_sent", "echo", args.min_completeness)
    c.check_completeness(
        load, "broadcast_recv", "broadcast_expected", "broadcast", args.min_completeness
    )
    if not is_client_only(args):
        c.check_server_stats(load, "server_stats")
    c.check_goroutines(load, "resources.goroutines_peak", args.max_goroutines_peak)
    if args.max_total_alloc_kb:
        alloc = c.get(load, "resources.total_alloc_kb")
        if alloc is not None:
            c.require(
                alloc <= args.max_total_alloc_kb,
                f"total_alloc_kb {alloc} > {args.max_total_alloc_kb} "
                f"(alloc regression threshold; field resources.total_alloc_kb)",
            )


def check_ramp(c, report, args):
    c.require(report.get("mode") == "ramp", f"report mode {report.get('mode')!r} != 'ramp'")
    stages = c.get(report, "stages")
    if not stages:
        c.fail("ramp report has no stages")
        return
    expected = None
    if args.expected_stages:
        try:
            expected = [int(x) for x in args.expected_stages.split(",") if x.strip()]
        except ValueError:
            c.fail(f"invalid --expected-stages value {args.expected_stages!r}")
            return
        got_targets = [st.get("target") for st in stages]
        if got_targets != expected:
            c.fail(f"stage targets {got_targets} != expected {expected}")

    for idx, st in enumerate(stages):
        prefix = f"stages[{idx}](target={st.get('target')})"
        target = c.get(st, "target")
        connected = c.get(st, "connected")
        auth_ok = c.get(st, "auth_ok")
        if target is not None and connected is not None:
            c.require(connected == target, f"{prefix}: connected {connected} != target {target}")
        if connected is not None and auth_ok is not None:
            c.require(auth_ok >= connected, f"{prefix}: auth_ok {auth_ok} < connected {connected}")
        status = c.get(st, "status")
        reason = c.get(st, "reason", default="", required=False)
        c.require(status == "pass", f"{prefix}: status {status!r} != 'pass' (reason={reason!r})")
        c.require(not reason, f"{prefix}: non-empty reason {reason!r}")
        c.require_zero(st, "ramp_errors", f"{prefix}: ramp errors")
        c.require_zero(st, "auth_errors", f"{prefix}: auth errors")
        c.require_zero(st, "echo_errs", f"{prefix}: echo errors")
        c.require_zero(st, "parse_errs", f"{prefix}: parse errors")
        c.require_zero(st, "bcast_errors", f"{prefix}: broadcast errors")
        c.check_completeness(st, "echo_recv", "echo_sent", f"{prefix} echo", args.min_completeness)
        c.check_completeness(
            st,
            "bcast_recv",
            "bcast_expected",
            f"{prefix} broadcast",
            args.min_completeness,
        )
        if not is_client_only(args):
            c.check_server_stats(st, "server_stats", prefix=prefix)
        c.check_goroutines(st, "resources.goroutines_peak", args.max_goroutines_peak)
        if args.max_rss_peak_kb:
            c.check_rss(st, "resources.rss_peak_kb", args.max_rss_peak_kb, required=True)

    final = c.get(report, "final")
    if final is None:
        return
    c.require_zero(final, "connect_errors", "final connect errors")
    c.require_zero(final, "auth_send_errors", "final auth send errors")
    c.require_zero(final, "callback_errors", "final callback errors")
    c.require_stop_err_ok(final, "stop_err")
    stop_reason = c.get(final, "stop_reason", default="", required=False)
    c.require(not stop_reason, f"final stop_reason {stop_reason!r} is non-empty")
    if not is_client_only(args):
        c.require_zero(final, "server_clients", "server clients after stop")
        if "server_spaces" in final:
            c.require_zero(final, "server_spaces", "server spaces after stop")
    if args.max_goroutines_after_slack > 0:
        gbase = c.get(final, "goroutines_base")
        gafter = c.get(final, "goroutines_after")
        if isinstance(gafter, (int, float)) and gafter > 0:
            base = gbase if isinstance(gbase, (int, float)) else 16
            limit = max(base + args.max_goroutines_after_slack, 16)
            c.require(
                gafter <= limit,
                f"final goroutines_after {gafter} did not roll back "
                f"(limit {limit} = base {base} + slack {args.max_goroutines_after_slack})",
            )
        else:
            c.fail(f"final goroutines_after invalid: {gafter!r}")
    if args.max_fds_after > 0:
        fds = c.get(final, "fds")
        c.require(
            isinstance(fds, (int, float)) and not isinstance(fds, bool) and 0 < fds <= args.max_fds_after,
            f"final fds {fds!r} did not roll back (expected 1..{args.max_fds_after})",
        )
    if expected is not None:
        clients_total = c.get(final, "clients_total")
        if clients_total is not None:
            c.require(
                clients_total == expected[-1],
                f"final clients_total {clients_total} != last stage {expected[-1]}",
            )


def check_server(c, report, args):
    c.require(
        report.get("role") == "server",
        f"report role {report.get('role')!r} != 'server'",
    )
    server = c.get(report, "server")
    if server is None:
        return
    c.require(
        server.get("role") == "server",
        f"server object role {server.get('role')!r} != 'server'",
    )
    stop_reason = c.get(server, "stop_reason")
    if stop_reason is not None:
        c.require(
            stop_reason in ("signal", "duration"),
            f"server stop_reason {stop_reason!r} not in ('signal', 'duration')",
        )
    c.require_stop_err_ok(server, "stop_err")
    c.require_zero(server, "auth_errors", "server auth errors")
    c.require_zero(server, "server_echo_errors", "server echo errors")
    c.require_zero(server, "callback_errors", "server callback errors")
    c.require_zero(server, "broadcast_errors", "server broadcast errors")

    stats = c.get(server, "server_stats")
    if stats is not None:
        zero_fields = (
            ("Clients", "server clients after stop"),
            ("Spaces", "server spaces after stop"),
            ("StopRemainingClients", "stop remaining clients"),
            ("SpaceBroadcastQueueFull", "broadcast queue full"),
            ("SpaceBroadcastFailed", "broadcast queue failed"),
            ("SpaceManagerShadowMismatches", "space manager shadow mismatches"),
            ("HeartbeatShadowMismatches", "heartbeat shadow mismatches"),
            ("BudgetAnomalies", "budget anomalies"),
            ("ForceSettledEntries", "force settled entries"),
            ("WriterPoolWriteErrors", "writer pool write errors"),
            ("WriterPoolWriteCloseErrors", "writer pool write close errors"),
            ("WriterPoolWriteTimeouts", "writer pool write timeouts"),
            ("WriterPoolDrainTimeouts", "writer pool drain timeouts"),
            ("WriterPoolForceClosed", "writer pool force closed"),
            ("WriterPoolPanics", "writer pool panics"),
            ("WriterPoolPendingClients", "writer pool pending clients"),
            ("WriterPoolOverflowWorkers", "writer pool overflow workers"),
        )
        for field, desc in zero_fields:
            c.require_zero(stats, field, desc)
        for field in (
            "GlobalQueuedBytes",
            "StopNotifyDropped",
            "SpaceBroadcastQueueBytes",
            "SpaceBroadcastQueueDepth",
            "SpaceBroadcastActiveTasks",
            "SpaceBroadcastAuthActive",
            "SpaceBroadcastAuthResidual",
        ):
            if field in stats:
                c.require_zero(stats, field)

    resources = c.get(server, "resources")
    if resources is None:
        return
    c.check_goroutines(resources, "goroutines_peak", args.max_goroutines_peak)
    if args.max_rss_peak_kb:
        c.check_rss(resources, "rss_peak_kb", args.max_rss_peak_kb, required=True)
    if args.max_total_alloc_kb:
        alloc = c.get(resources, "total_alloc_kb")
        if alloc is not None:
            c.require(
                alloc <= args.max_total_alloc_kb,
                f"total_alloc_kb {alloc} > {args.max_total_alloc_kb} "
                f"(alloc regression threshold; field server.resources.total_alloc_kb)",
            )
    if args.max_goroutines_after_slack > 0:
        gbase = c.get(resources, "goroutines_before", default=None, required=False)
        gafter = c.get(resources, "goroutines_after")
        if isinstance(gafter, (int, float)) and gafter > 0:
            base = gbase if isinstance(gbase, (int, float)) else 16
            limit = max(base + args.max_goroutines_after_slack, 16)
            c.require(
                gafter <= limit,
                f"server goroutines_after {gafter} did not roll back "
                f"(limit {limit} = base {base} + slack {args.max_goroutines_after_slack})",
            )
        else:
            c.fail(f"server goroutines_after invalid: {gafter!r}")
    if args.max_fds_after > 0:
        fds = c.get(resources, "fds")
        c.require(
            isinstance(fds, (int, float))
            and not isinstance(fds, bool)
            and 0 < fds <= args.max_fds_after,
            f"server fds {fds!r} did not roll back (expected 1..{args.max_fds_after})",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=("load", "ramp"), default=None)
    parser.add_argument("--report", required=True, help="path to loadtest JSON report")
    parser.add_argument("--rc", type=int, required=True, help="loadtest process exit code")
    parser.add_argument("--label", default="loadtest")
    parser.add_argument(
        "--role",
        choices=("all", "server", "client"),
        default=None,
        help=(
            "expected report role; client enables client-only/driver validation "
            "(requires report.role=='client', skips server_stats and server-side "
            "cleanup fields such as final.server_clients/server_spaces, still checks "
            "driver completeness/errors/latency/resources); server enables "
            "server-only validation (requires report.role=='server' and report.server, "
            "checks server stop/errors/server_stats cleanup/resources, does not "
            "require load/stages and ignores --kind). Omit for legacy strict checks."
        ),
    )
    parser.add_argument("--min-completeness", type=float, default=99.9)
    parser.add_argument("--max-goroutines-peak", type=int, required=True)
    parser.add_argument("--max-rss-peak-kb", type=int, default=0)
    parser.add_argument("--max-total-alloc-kb", type=int, default=0)
    parser.add_argument(
        "--max-goroutines-after-slack",
        type=int,
        default=0,
        help="ramp 收尾 goroutine 回落检查：要求 final.goroutines_after <= max(base+slack,16)；0 表示关闭",
    )
    parser.add_argument(
        "--max-fds-after",
        type=int,
        default=0,
        help="ramp 收尾 FD 回落检查：要求 1 <= final.fds <= 该上限；0 表示关闭",
    )
    parser.add_argument("--expected-stages", default="")
    args = parser.parse_args()
    if not is_server_only(args) and args.kind is None:
        parser.error("--kind is required unless --role server")

    c = Checker(args.label)
    check_common(c, None, args.rc)
    try:
        with open(args.report, "r", encoding="utf-8") as fh:
            report = json.load(fh)
    except FileNotFoundError:
        c.fail(f"report file not found: {args.report}")
        report = None
    except (OSError, json.JSONDecodeError) as exc:
        c.fail(f"cannot read/parse report {args.report}: {exc}")
        report = None

    if report is not None:
        if args.role is not None:
            c.require(
                report.get("role") == args.role,
                f"report role {report.get('role')!r} != requested --role {args.role!r}",
            )
        if is_server_only(args):
            check_server(c, report, args)
        elif args.kind == "load":
            check_load(c, report, args)
        else:
            check_ramp(c, report, args)

    if c.errors:
        print(
            f"FAILED [{args.label}]: {len(c.errors)} threshold/contract violation(s); "
            f"report={args.report}",
            file=sys.stderr,
        )
        return 1
    c.ok("all loadtest smoke thresholds passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
