#!/usr/bin/env python3
"""P4 old-switch rollback drill runner (repository-side local evidence only).

Runs a fixed set of existing Go tests that verify each defaultized switch can
be rolled back to its legacy/opt-in behaviour independently, and archives the
actual command, return code, duration and output under an explicit output
directory. It does not change defaults, delete old paths, run external
environments or sign off anything.

Usage:
  python3 .github/scripts/p0_rollback_drill.py --self-test
  python3 .github/scripts/p0_rollback_drill.py --dry-run
  python3 .github/scripts/p0_rollback_drill.py --execute \
      --output-dir testdata/bench/p0-rollback-drill-2027-01-01
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

DRILL_VERSION = 1

DISCLAIMER = (
    "Local loopback/repository test drill only; NOT external review, "
    "certification, sign-off or production rollback evidence."
)
DISCLAIMERS = [
    DISCLAIMER,
    "Only existing Go tests are executed; defaults, public API and old paths "
    "are not modified.",
    "A passing drill demonstrates the rollback test suite for the listed "
    "switches, not that P4 deletion criteria or gray windows are satisfied.",
]

# Each drill maps a P4 proposal switch/default to an explicit rollback path and
# the existing tests that exercise the default and/or fallback behaviour.
DRILLS: List[Dict[str, Any]] = [
    {
        "id": "root-defaultization-contract",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "root opt-in defaults (writer_pool/broadcast_async/callback/logsample/stop_notify/framepool)",
        "default": "writer_pool_enabled=false; space_broadcast_async_enabled=false; callback/logsample/stop_notify legacy/sync; FramePool nil",
        "rollback": "keep/restore legacy or zero-value opt-in defaults",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestDefaultizationContractDefaultsOff|TestDefaultizationContractMapRangeOptimizationKeepsOptInDefaults)$",
            ".",
        ],
    },
    {
        "id": "heartbeat-scan-legacy",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "heartbeat_scan_mode",
        "default": "index (empty normalized by ApplyDefaults)",
        "rollback": "explicit heartbeat_scan_mode=legacy",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestHeartbeatScanConfigValidateAndDefaults|TestHeartbeatShadowMismatchFallbackAndReload|TestHeartbeatIndexCompatAndHelperBranches)$",
            ".",
        ],
    },
    {
        "id": "shared-payload-legacy-billing",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "shared_payload_single_charge / shared_payload_legacy_billing",
        "default": "single charge true; legacy billing false",
        "rollback": "JSON shared_payload_single_charge=false or Go shared_payload_legacy_billing=true",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestSharedFrameBudgetSingleChargeCountsFrameOnce|TestSharedFrameBudgetDefaultLogicalRegression|TestDefaultizationContractDefaultsOff)$",
            ".",
        ],
    },
    {
        "id": "root-config-explicit-fallbacks",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "heartbeat_scan_mode / shared_payload_single_charge / server_clients_shards / on_connect_combined_quota / client_error_report_mode",
        "default": "index / single charge / 16 shards / combined quota / sync",
        "rollback": "explicit legacy values or legacy_* booleans",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^TestDefaultizationCompatDefaultsAndExplicitFallbacks$",
            "./internal/config",
        ],
    },
    {
        "id": "clients-shards-fallback",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "server_clients_shards / ws.NewMap shards",
        "default": "server clients shards 16; NewMap 16 shards",
        "rollback": "JSON server_clients_shards=0/1 or NewShardedMap(0/1)",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestServerClientsShardsPilot|TestShardedMapNormalizeAndShardCount|TestShardedMapMatrixNilAndZero|TestPF05ShardedSnapshotIntoConcurrentReuse)$",
            ".", "./internal/pkg/concurrentmap",
        ],
    },
    {
        "id": "on-connect-quota-legacy",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "on_connect_combined_quota",
        "default": "true (combined active+residual quota)",
        "rollback": "JSON/Go explicit false or on_connect_combined_quota_legacy=true",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestOnConnectCombinedQuotaDefaultHelper|TestOnConnectCombinedQuotaOffKeepsSeparateLimits|TestCombinedQuotaExplicitOffRejectBranches|TestOnConnectCombinedQuotaConfig)$",
            ".", "./internal/config",
        ],
    },
    {
        "id": "client-error-report-mode",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "client_error_report_mode / wait timeout",
        "default": "sync / 500ms",
        "rollback": "explicit sync or omit; async remains opt-in",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestClientErrorReportAsyncServerQueueOrderAndDrain|TestClientErrorReportAsyncServerNilFallback|TestClientErrorReportWaitConfigErrorAliasContract|TestClientErrorReportModeConfig)$",
            ".", "./internal/config",
        ],
    },
    {
        "id": "protocol-v1-lenient-fallback",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "protocol_version / malformed_frame_policy",
        "default": "auto (prefer v2) / strict",
        "rollback": "explicit protocol_version=v1; malformed_frame_policy=default or lenient",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestProtocolDefaultE2E|TestMalformedFramePolicies|TestRound2MalformedFrameReportsAndCloses)$",
            ".",
        ],
    },
    {
        "id": "connect-opt-in-legacy-defaults",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "connect WriteEngineMode/AuthGateMode/CloseOwnerIndexMode/ReconnectSupervisorMode/ClientsRegistryMode/SendQueue/Outbox",
        "default": "legacy/legacy_compat/legacy_gid/supervisor legacy/legacy/disabled",
        "rollback": "keep/restore explicit legacy mode values and disabled queues",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^(TestWriteEngineConfigValidationAndModes|TestAuthGateModesAndCompatMatrix|TestCloseOwnerIndexModeValidationAndBranches|TestReconnectSupervisorGenerationFencing|TestClientsRegistryModesAndApis|TestPF11ClientServerManualClientsAndRegistrySignature|TestOutboxConfigAndDisconnectedEnqueue)$",
            "./connect",
        ],
    },
    {
        "id": "spacemanager-fallback",
        "criterion": "proposal 4.3 #5 (old-switch rollback drill)",
        "switch": "internal/spacemanager sharding / single source manager",
        "default": "manager mode with 32 shards",
        "rollback": "legacy adapter mode / existing manager APIs",
        "argv": [
            "go", "test", "-count=1", "-v", "-run",
            "^TestPF01",
            "./internal/spacemanager",
        ],
    },
]


class ValidationError(ValueError):
    """Raised for invalid arguments or unsafe output paths."""


def repo_root_default() -> Path:
    return Path(__file__).resolve().parents[2]


def resolve_under_repo(value: str, repo_root: Path) -> Path:
    p = Path(value).expanduser()
    if not p.is_absolute():
        p = repo_root / p
    return p.resolve()


def check_output_dir(path: Path, repo_root: Path) -> None:
    if path == Path(path.anchor):
        raise ValidationError(f"--output-dir must not be a filesystem root: {path}")
    if path == repo_root or path in repo_root.parents:
        raise ValidationError("--output-dir must not be the repo root or an ancestor")
    if ".git" in path.parts:
        raise ValidationError("--output-dir must not be inside .git")
    if path.exists() and not path.is_dir():
        raise ValidationError(f"--output-dir exists and is not a directory: {path}")
    if path.exists() and any(path.iterdir()):
        raise ValidationError(f"--output-dir must be empty or non-existent: {path}")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def sanitize_text(text: str, repo_root: Path) -> str:
    text = text.replace(str(repo_root), "<REPO_ROOT>")
    text = re.sub(r"/tmp/[A-Za-z0-9._@%+/\-]+", "<TMP_PATH>", text)
    return text


def run_drill(drill: Dict[str, Any], repo_root: Path, timeout: int) -> Dict[str, Any]:
    started = _dt.datetime.now(_dt.timezone.utc)
    argv = list(drill["argv"])
    returncode = 127
    timed_out = False
    stdout = ""
    stderr = ""
    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(repo_root),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=(os.name == "posix"),
            text=True,
        )
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
            returncode = proc.returncode if proc.returncode is not None else 1
        except subprocess.TimeoutExpired:
            timed_out = True
            returncode = 124
            if os.name == "posix":
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError, OSError):
                    proc.kill()
            else:
                proc.kill()
            stdout, stderr = proc.communicate(timeout=10)
    except OSError as exc:
        stderr = f"{type(exc).__name__}: {exc}"
    finished = _dt.datetime.now(_dt.timezone.utc)
    duration = round((finished - started).total_seconds(), 3)
    stdout = sanitize_text(stdout or "", repo_root)
    stderr = sanitize_text(stderr or "", repo_root)
    if timed_out:
        status = "timeout"
    elif returncode == 0:
        status = "passed"
    else:
        status = "failed"
    return {
        "id": drill["id"],
        "criterion": drill["criterion"],
        "switch": drill["switch"],
        "default": drill["default"],
        "rollback": drill["rollback"],
        "argv": argv,
        "returncode": returncode,
        "timed_out": timed_out,
        "status": status,
        "duration_seconds": duration,
        "started_at": started.isoformat(),
        "finished_at": finished.isoformat(),
        "_stdout": stdout,
        "_stderr": stderr,
    }


def write_archive(
    drills: Sequence[Dict[str, Any]], output_dir: Path, repo_root: Path, timeout: int
) -> Dict[str, Any]:
    logs_dir = output_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    results: List[Dict[str, Any]] = []
    for item in drills:
        log_rel = f"logs/{item['id']}.log"
        log_path = output_dir / log_rel
        text = (
            f"$ {item['argv']}\n"
            f"status={item['status']} rc={item['returncode']} duration={item['duration_seconds']}s\n"
            f"--- stdout ---\n{item.pop('_stdout')}\n--- stderr ---\n{item.pop('_stderr')}\n"
        )
        log_path.write_text(text, encoding="utf-8")
        item["log"] = log_rel
        results.append(item)
    passed = sum(1 for r in results if r["status"] == "passed")
    summary = {
        "drill_version": DRILL_VERSION,
        "generated_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
        "mode": "execute",
        "disclaimer": DISCLAIMER,
        "disclaimers": list(DISCLAIMERS),
        "p4_deletion_claimed": False,
        "defaults_changed": False,
        "old_paths_deleted": False,
        "parameters": {"repo_root": ".", "timeout_seconds": timeout},
        "totals": {
            "planned": len(DRILLS),
            "run": len(results),
            "passed": passed,
            "failed": len(results) - passed,
            "all_passed": passed == len(results),
        },
        "drills": results,
    }
    summary_path = output_dir / "summary.json"
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    files = sorted(
        str(p.relative_to(output_dir))
        for p in output_dir.rglob("*")
        if p.is_file() and p.name not in ("manifest.sha256",)
    )
    manifest_lines = [f"{sha256_file(output_dir / rel)}  {rel}" for rel in files]
    (output_dir / "manifest.sha256").write_text(
        "\n".join(manifest_lines) + "\n", encoding="utf-8"
    )
    return summary


def self_test() -> None:
    assert DRILLS, "drill list must not be empty"
    ids = [d["id"] for d in DRILLS]
    assert len(ids) == len(set(ids)), "duplicate drill ids"
    for d in DRILLS:
        assert d["argv"] and d["argv"][0] == "go"
        assert "test" in d["argv"]
        assert any(a.startswith("^Test") or a.startswith("^(Test") for a in d["argv"])
        assert all("\x00" not in a for a in d["argv"])
    repo = Path("/data/code/git/ws")
    for bad in (Path("/"), repo, repo.parent, repo / ".git" / "x"):
        try:
            check_output_dir(bad, repo)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"unsafe output dir accepted: {bad}")
    good = Path("/tmp/p0-rollback-selftest-not-created")
    check_output_dir(good, repo)
    text = sanitize_text(f"path {repo}/a /tmp/abc/x", repo)
    assert "<REPO_ROOT>" in text and "<TMP_PATH>" in text
    summary = {
        "drills": [
            {"id": "x", "status": "passed"},
            {"id": "y", "status": "failed"},
        ]
    }
    passed = sum(1 for r in summary["drills"] if r["status"] == "passed")
    assert passed == 1 and len(summary["drills"]) - passed == 1
    print("P0-ROLLBACK-DRILL SELF-TEST OK (no subprocesses, no filesystem writes)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true", help="execute the drill plan")
    mode.add_argument("--dry-run", action="store_true", help="print the plan only (default)")
    parser.add_argument("--output-dir", default="", help="explicit empty output directory")
    parser.add_argument("--timeout", type=int, default=900, help="per-command timeout seconds")
    parser.add_argument("--repo-root", default="", help="repository root")
    parser.add_argument("--self-test", action="store_true")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        return 0
    repo_root = (
        Path(args.repo_root).resolve() if args.repo_root else repo_root_default()
    )
    if args.timeout <= 0:
        raise SystemExit("--timeout must be positive")
    if not args.execute:
        print("P0-ROLLBACK-DRILL DRY-RUN: no processes started and no files written")
        for d in DRILLS:
            print(f"[{d['id']}] {d['switch']} -> {d['rollback']}")
            print(f"  $ {' '.join(d['argv'])}")
        print(f"drills={len(DRILLS)}")
        return 0
    if not args.output_dir.strip():
        raise SystemExit("--execute requires --output-dir")
    output_dir = resolve_under_repo(args.output_dir, repo_root)
    check_output_dir(output_dir, repo_root)
    output_dir.mkdir(parents=True, exist_ok=True)
    results = [run_drill(d, repo_root, args.timeout) for d in DRILLS]
    summary = write_archive(results, output_dir, repo_root, args.timeout)
    print(
        f"P0-ROLLBACK-DRILL DONE: {summary['totals']['passed']}/{summary['totals']['planned']} passed"
    )
    print(f"SUMMARY: {output_dir / 'summary.json'}")
    print(f"MANIFEST: {output_dir / 'manifest.sha256'}")
    return 0 if summary["totals"]["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
