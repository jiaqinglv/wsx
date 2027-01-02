#!/usr/bin/env python3
"""Tests for check_loadtest.py --role server/client/default behavior."""

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "check_loadtest.py")


def valid_server_report():
    return {
        "mode": "load",
        "role": "server",
        "profile": "performance",
        "config": "example/config.json",
        "addr": "127.0.0.1:18080",
        "auth_mode": "ws",
        "server": {
            "role": "server",
            "write_model": "pool",
            "write_pool_workers": 4,
            "stop_reason": "signal",
            "stop_err": "<nil>",
            "auth_errors": 0,
            "server_echo_errors": 0,
            "callback_errors": 0,
            "broadcast_errors": 0,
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
                "goroutines_before": 20,
                "goroutines_peak": 1000,
                "goroutines_after": 20,
                "rss_peak_kb": 100000,
                "fds": 10,
                "total_alloc_kb": 1024,
            },
        },
    }


def valid_client_ramp_report():
    return {
        "mode": "ramp",
        "role": "client",
        "stages": [
            {
                "role": "client",
                "target": 100,
                "connected": 100,
                "auth_ok": 100,
                "status": "pass",
                "reason": "",
                "ramp_errors": 0,
                "auth_errors": 0,
                "echo_errs": 0,
                "parse_errs": 0,
                "bcast_errors": 0,
                "echo_recv": 100,
                "echo_sent": 100,
                "bcast_recv": 100,
                "bcast_expected": 100,
                "resources": {
                    "goroutines_peak": 1000,
                    "goroutines_after": 30,
                    "rss_peak_kb": 100000,
                    "fds": 20,
                },
            }
        ],
        "final": {
            "clients_total": 100,
            "connect_errors": 0,
            "auth_send_errors": 0,
            "callback_errors": 0,
            "stop_err": "<nil>",
            "stop_reason": "",
            "goroutines_base": 20,
            "goroutines_after": 30,
            "fds": 20,
        },
    }


class CheckLoadtestTest(unittest.TestCase):
    def run_checker(self, report, *extra_args):
        fd, path = tempfile.mkstemp(suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(report, fh)
            cmd = [sys.executable, SCRIPT, "--report", path, "--rc", "0", *extra_args]
            proc = subprocess.run(cmd, capture_output=True, text=True)
            return proc.returncode, proc.stdout + proc.stderr
        finally:
            os.unlink(path)

    def server_args(self, **overrides):
        args = {
            "--role": "server",
            "--max-goroutines-peak": "5000",
            "--max-rss-peak-kb": "1000000",
            "--max-goroutines-after-slack": "64",
            "--max-fds-after": "128",
            "--max-total-alloc-kb": "524288",
        }
        args.update(overrides)
        flat = []
        for key, value in args.items():
            if value is None:
                continue
            flat.extend([key, str(value)])
        return flat

    def test_server_only_valid_report_passes_without_kind(self):
        rc, out = self.run_checker(valid_server_report(), *self.server_args())
        self.assertEqual(rc, 0, out)
        self.assertIn("all loadtest smoke thresholds passed", out)

    def test_server_only_valid_report_passes_with_kind(self):
        rc, out = self.run_checker(
            valid_server_report(), "--kind", "load", *self.server_args()
        )
        self.assertEqual(rc, 0, out)

    def test_server_only_rejects_client_report(self):
        report = valid_client_ramp_report()
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("report role 'client' != 'server'", out)

    def test_server_only_requires_server_object(self):
        report = valid_server_report()
        del report["server"]
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("missing field 'server'", out)

    def test_server_only_rejects_bad_server_role(self):
        report = valid_server_report()
        report["server"]["role"] = "all"
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("server object role 'all' != 'server'", out)

    def test_server_only_rejects_nonzero_error_counters(self):
        report = valid_server_report()
        report["server"]["auth_errors"] = 3
        report["server"]["callback_errors"] = 1
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("server auth errors must be 0", out)
        self.assertIn("server callback errors must be 0", out)

    def test_server_only_rejects_nonzero_stop_err_and_bad_reason(self):
        report = valid_server_report()
        report["server"]["stop_err"] = "deadline exceeded"
        report["server"]["stop_reason"] = ""
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("stop error must be nil", out)
        self.assertIn("server stop_reason ''", out)

    def test_server_only_rejects_cleanup_and_shadow_leaks(self):
        report = valid_server_report()
        stats = report["server"]["server_stats"]
        stats["Clients"] = 2
        stats["Spaces"] = 1
        stats["SpaceBroadcastQueueFull"] = 1
        stats["HeartbeatShadowMismatches"] = 1
        stats["WriterPoolPendingClients"] = 1
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        for needle in (
            "server clients after stop must be 0",
            "server spaces after stop must be 0",
            "broadcast queue full must be 0",
            "heartbeat shadow mismatches must be 0",
            "writer pool pending clients must be 0",
        ):
            self.assertIn(needle, out)

    def test_server_only_rejects_resource_regressions(self):
        report = valid_server_report()
        res = report["server"]["resources"]
        res["goroutines_peak"] = 9000
        res["rss_peak_kb"] = 2000000
        res["goroutines_after"] = 500
        res["fds"] = 300
        res["total_alloc_kb"] = 999999
        rc, out = self.run_checker(report, *self.server_args())
        self.assertNotEqual(rc, 0, out)
        self.assertIn("goroutine peak 9000 > 5000", out)
        self.assertIn("RSS peak 2000000 KB > 1000000 KB", out)
        self.assertIn("server goroutines_after 500 did not roll back", out)
        self.assertIn("server fds 300 did not roll back", out)
        self.assertIn("total_alloc_kb 999999 > 524288", out)

    def test_client_role_unchanged(self):
        report = copy.deepcopy(valid_client_ramp_report())
        rc, out = self.run_checker(
            report,
            "--kind", "ramp",
            "--role", "client",
            "--expected-stages", "100",
            "--max-goroutines-peak", "5000",
            "--max-rss-peak-kb", "1000000",
            "--max-goroutines-after-slack", "64",
            "--max-fds-after", "128",
        )
        self.assertEqual(rc, 0, out)

    def test_default_strict_still_rejects_client_report_without_server_stats(self):
        rc, out = self.run_checker(
            valid_client_ramp_report(),
            "--kind", "ramp",
            "--max-goroutines-peak", "5000",
        )
        self.assertNotEqual(rc, 0, out)
        self.assertIn("missing field 'server_stats.SpaceBroadcastQueueFull'", out)

    def test_kind_required_outside_server_role(self):
        rc, out = self.run_checker(
            valid_client_ramp_report(), "--role", "client", "--max-goroutines-peak", "5000"
        )
        self.assertNotEqual(rc, 0, out)
        self.assertIn("--kind is required unless --role server", out)


if __name__ == "__main__":
    unittest.main()
