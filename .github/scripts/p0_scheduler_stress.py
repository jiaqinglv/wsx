#!/usr/bin/env python3
"""Scheduler variation / stress harness for P0 tests (repository-side aid).

Default action runs, via subprocess, the same `go test -race -shuffle=on`
invocation across a small matrix of GOMAXPROCS (1, 2, 4) and test binary
`-cpu` (1, 2, 4) values:

    go test -race -shuffle=on -count=N -cpu C -run PATTERN ./connect

with GOMAXPROCS set per case in the child environment.

SCOPE AND LIMITS (important):
  - This is scheduler variation / stress only. It exercises different
    goroutine scheduling interleavings by combining shuffled test order,
    repeated runs, GOMAXPROCS, and runtime -cpu settings.
  - It is NOT a proof, NOT a model checker, and NOT external review or
    sign-off. A zero exit code on a case only reports the actual local
    `go test` command result for that case at that moment; it does not
    establish the absence of races or bugs.
  - The script performs no network operations and makes no privileged
    changes. It only spawns local `go test` processes (unless --dry-run or
    --self-test is used).
  - By default nothing is written to the repository; use --report PATH to
    explicitly write a JSON summary.

Usage:
  python3 .github/scripts/p0_scheduler_stress.py
  python3 .github/scripts/p0_scheduler_stress.py --repo-root PATH --count 3
  python3 .github/scripts/p0_scheduler_stress.py --dry-run --count 2
  python3 .github/scripts/p0_scheduler_stress.py --report /tmp/p0_sched.json
  python3 .github/scripts/p0_scheduler_stress.py --self-test
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import platform
import re
import shlex
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple

GOMAXPROCS_MATRIX: Tuple[int, ...] = (1, 2, 4)
CPU_MATRIX: Tuple[int, ...] = (1, 2, 4)
DEFAULT_COUNT = 1
DEFAULT_TIMEOUT_SECONDS = 900
DEFAULT_PATTERN = "TestP0"
PACKAGE = "./connect"
OUTPUT_TAIL_CHARS = 4000

DISCLAIMER = (
    "Scheduler variation / stress harness only: NOT a proof, NOT a model "
    "checker, and NOT external review/sign-off. Each exit-0 row reflects "
    "only the actual local `go test` command result for that case."
)

# Conservative allowlist for the -run regexp value. Commands are executed
# with argv lists (no shell), and this additionally rejects shell-looking
# metacharacters and whitespace.
SAFE_PATTERN_RE = re.compile(r"^[A-Za-z0-9_./*+?()\[\]^|/-]+$")
MAX_PATTERN_LENGTH = 256


class ValidationError(ValueError):
    """Raised for invalid user-supplied arguments."""


def positive_int(raw: str) -> int:
    """Argparse type: require a positive base-10 integer (no sign tricks)."""
    text = str(raw).strip()
    if not re.fullmatch(r"[0-9]+", text):
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {raw!r}")
    value = int(text, 10)
    if value <= 0:
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {raw!r}")
    return value


def validate_pattern(pattern: str) -> str:
    """Validate the go test -run pattern against a conservative allowlist."""
    if not isinstance(pattern, str) or not pattern:
        raise ValidationError("--pattern must be a non-empty string")
    if len(pattern) > MAX_PATTERN_LENGTH:
        raise ValidationError(
            f"--pattern too long ({len(pattern)} > {MAX_PATTERN_LENGTH})"
        )
    if pattern.startswith("-"):
        raise ValidationError("--pattern must not start with '-'")
    if not SAFE_PATTERN_RE.fullmatch(pattern):
        raise ValidationError(
            "--pattern contains unsafe characters; allowed: letters, digits, "
            "and _ . / * + ? ( ) [ ] ^ | -"
        )
    return pattern


def build_argv(gomaxprocs: int, cpu: int, count: int, pattern: str) -> List[str]:
    """Build the exact argv for one matrix case (no shell involved)."""
    return [
        "go",
        "test",
        "-race",
        "-shuffle=on",
        f"-count={count}",
        "-cpu",
        str(cpu),
        PACKAGE,
        "-run",
        pattern,
    ]


def build_case_env(gomaxprocs: int, base_env: Dict[str, str] | None = None) -> Dict[str, str]:
    """Return a child environment copy with GOMAXPROCS overridden for this case."""
    env = dict(os.environ if base_env is None else base_env)
    env["GOMAXPROCS"] = str(gomaxprocs)
    return env


def build_cases(
    count: int, pattern: str, base_env: Dict[str, str] | None = None
) -> List[Dict[str, Any]]:
    """Generate the full matrix of cases with argv and child env."""
    cases: List[Dict[str, Any]] = []
    for gomaxprocs in GOMAXPROCS_MATRIX:
        for cpu in CPU_MATRIX:
            argv = build_argv(gomaxprocs, cpu, count, pattern)
            env = build_case_env(gomaxprocs, base_env)
            cases.append(
                {
                    "name": f"gomaxprocs={gomaxprocs},cpu={cpu}",
                    "gomaxprocs": gomaxprocs,
                    "cpu": cpu,
                    "argv": argv,
                    "command": format_command(argv, gomaxprocs),
                    "env_overrides": {"GOMAXPROCS": str(gomaxprocs)},
                    "env": env,
                }
            )
    return cases


def format_command(argv: Sequence[str], gomaxprocs: int) -> str:
    """Render an argv list as a copy-pasteable shell command with env."""
    return f"GOMAXPROCS={gomaxprocs} " + shlex.join(list(argv))


def tail_text(data: bytes, limit: int = OUTPUT_TAIL_CHARS) -> Tuple[str, bool]:
    """Decode bytes and keep at most `limit` trailing characters."""
    text = data.decode("utf-8", errors="replace")
    if len(text) <= limit:
        return text, False
    return text[-limit:], True


def run_case(case: Dict[str, Any], cwd: Path, timeout_seconds: int) -> Dict[str, Any]:
    """Run one case with a bounded timeout, killing the whole process group."""
    started = _dt.datetime.now(_dt.timezone.utc)
    argv = list(case["argv"])
    env = dict(case["env"])
    timed_out = False
    combined = b""
    returncode = 127

    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(cwd),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=(os.name == "posix"),
        )
    except OSError as exc:
        elapsed = (_dt.datetime.now(_dt.timezone.utc) - started).total_seconds()
        return {
            **{k: case[k] for k in ("name", "gomaxprocs", "cpu", "argv", "command")},
            "env_overrides": case["env_overrides"],
            "returncode": 127,
            "timed_out": False,
            "duration_seconds": round(elapsed, 3),
            "status": "spawn-error",
            "output_tail": f"{type(exc).__name__}: {exc}",
            "output_truncated": False,
        }

    try:
        out, _ = proc.communicate(timeout=timeout_seconds)
        combined = out or b""
        returncode = proc.returncode if proc.returncode is not None else 1
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        returncode = 124
        partial = exc.output or b""
        if os.name == "posix":
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                try:
                    proc.kill()
                except OSError:
                    pass
        else:
            try:
                proc.kill()
            except OSError:
                pass
        try:
            rest, _ = proc.communicate(timeout=10)
        except (subprocess.TimeoutExpired, OSError):
            rest = b""
        combined = partial + (rest or b"")

    elapsed = (_dt.datetime.now(_dt.timezone.utc) - started).total_seconds()
    output_tail, truncated = tail_text(combined)
    if timed_out:
        status = "timeout"
    elif returncode == 0:
        status = "exit0"
    else:
        status = f"exit{returncode}"

    return {
        **{k: case[k] for k in ("name", "gomaxprocs", "cpu", "argv", "command")},
        "env_overrides": case["env_overrides"],
        "returncode": returncode,
        "timed_out": timed_out,
        "duration_seconds": round(elapsed, 3),
        "status": status,
        "output_tail": output_tail,
        "output_truncated": truncated,
    }


def summarize(results: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Summarize actual local command results without over-claiming."""
    exit0 = sum(1 for r in results if r["returncode"] == 0 and not r["timed_out"])
    timed_out = sum(1 for r in results if r["timed_out"])
    failed = len(results) - exit0
    return {
        "total": len(results),
        "exit_zero_cases": exit0,
        "failed_or_timed_out_cases": failed,
        "timed_out_cases": timed_out,
        "all_cases_exit_zero": failed == 0,
        "note": (
            "Counts reflect only actual local `go test` exit statuses for this "
            "scheduler variation run; this is not proof/model checking or sign-off."
        ),
    }


def print_table(results: Sequence[Dict[str, Any]]) -> None:
    """Print a plain-text summary table of per-case results."""
    headers = ("CASE", "GOMAXPROCS", "CPU", "RC", "DURATION_S", "STATUS")
    rows = [
        (
            r["name"],
            str(r["gomaxprocs"]),
            str(r["cpu"]),
            str(r["returncode"]),
            f"{r['duration_seconds']:.3f}",
            r["status"],
        )
        for r in results
    ]
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*headers))
    print(fmt.format(*("-" * w for w in widths)))
    for row in rows:
        print(fmt.format(*row))


def make_environment(root: Path, args: argparse.Namespace) -> Dict[str, Any]:
    """Describe the local environment and configuration for the JSON report."""
    tracked_env = {
        key: os.environ[key]
        for key in ("GOFLAGS", "GORACE", "GOMAXPROCS")
        if key in os.environ
    }
    return {
        "script": "p0_scheduler_stress.py",
        "repo_root": str(root),
        "platform": platform.platform(),
        "python_version": sys.version.split()[0],
        "package": PACKAGE,
        "pattern": args.pattern,
        "count": args.count,
        "timeout_seconds": args.timeout,
        "gomaxprocs_matrix": list(GOMAXPROCS_MATRIX),
        "cpu_matrix": list(CPU_MATRIX),
        "base_env_subset": tracked_env,
    }


def write_report(path: Path, payload: Dict[str, Any]) -> None:
    """Write the JSON summary to an explicitly requested path."""
    if path.parent and str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def self_test() -> None:
    """Pure in-memory checks: no subprocesses and no filesystem writes."""
    # Argument validation helpers.
    assert positive_int("1") == 1
    assert positive_int("3") == 3
    for bad in ("0", "-1", "+2", "1.5", "abc", "", " 0"):
        try:
            positive_int(bad)
        except argparse.ArgumentTypeError:
            pass
        else:
            raise AssertionError(f"positive_int accepted invalid value {bad!r}")

    # Pattern validation: accept normal go test regexp forms, reject unsafe/empty.
    for good in ("TestP0", "TestP0.*", "TestP0/Sub", "TestP0|TestP0X"):
        assert validate_pattern(good) == good
    for bad in (
        "",
        "-run",
        "TestP0$",
        "Test P0",
        "TestP0;rm",
        "TestP0&&id",
        "TestP0`id`",
        "TestP0$(id)",
        "TestP0\nTestX",
        "TestP0'quote",
        'TestP0"quote',
        "TestP0>out",
        "TestP0&",
        "x" * (MAX_PATTERN_LENGTH + 1),
    ):
        try:
            validate_pattern(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"validate_pattern accepted unsafe value {bad!r}")

    # Command generation.
    argv = build_argv(2, 4, 3, "TestP0")
    assert argv == [
        "go",
        "test",
        "-race",
        "-shuffle=on",
        "-count=3",
        "-cpu",
        "4",
        "./connect",
        "-run",
        "TestP0",
    ], argv

    base_env = {"PATH": "/usr/bin", "GOMAXPROCS": "8", "HOME": "/tmp/home"}
    cases = build_cases(count=2, pattern="TestP0", base_env=base_env)
    assert len(cases) == len(GOMAXPROCS_MATRIX) * len(CPU_MATRIX) == 9, len(cases)
    seen_pairs = set()
    for case in cases:
        pair = (case["gomaxprocs"], case["cpu"])
        assert pair not in seen_pairs
        seen_pairs.add(pair)
        assert case["argv"][5] == "-cpu" and case["argv"][6] == str(case["cpu"])
        assert case["argv"][7] == PACKAGE
        assert case["argv"][-2:] == ["-run", "TestP0"]
        assert "-count=2" in case["argv"]
        assert case["env"]["GOMAXPROCS"] == str(case["gomaxprocs"])
        assert case["env"]["PATH"] == "/usr/bin"
        assert base_env["GOMAXPROCS"] == "8"  # base env not mutated
        planned = format_command(case["argv"], case["gomaxprocs"])
        assert planned.startswith(f"GOMAXPROCS={case['gomaxprocs']} go test "), planned
        assert shlex.split(planned) == [
            f"GOMAXPROCS={case['gomaxprocs']}",
            *case["argv"],
        ], shlex.split(planned)

    # Output tail handling and summary/report serialization (in memory only).
    tail, truncated = tail_text(b"abcdef", limit=3)
    assert tail == "def" and truncated is True
    tail, truncated = tail_text(b"abc", limit=3)
    assert tail == "abc" and truncated is False

    fake_results = [
        {
            "name": "gomaxprocs=1,cpu=1",
            "gomaxprocs": 1,
            "cpu": 1,
            "argv": argv,
            "command": format_command(argv, 1),
            "env_overrides": {"GOMAXPROCS": "1"},
            "returncode": 0,
            "timed_out": False,
            "duration_seconds": 0.5,
            "status": "exit0",
            "output_tail": "ok",
            "output_truncated": False,
        },
        {
            "name": "gomaxprocs=1,cpu=2",
            "gomaxprocs": 1,
            "cpu": 2,
            "argv": argv,
            "command": format_command(argv, 1),
            "env_overrides": {"GOMAXPROCS": "1"},
            "returncode": 124,
            "timed_out": True,
            "duration_seconds": 2.0,
            "status": "timeout",
            "output_tail": "",
            "output_truncated": False,
        },
    ]
    summary = summarize(fake_results)
    assert summary["total"] == 2
    assert summary["exit_zero_cases"] == 1
    assert summary["failed_or_timed_out_cases"] == 1
    assert summary["timed_out_cases"] == 1
    assert summary["all_cases_exit_zero"] is False
    payload = {
        "disclaimer": DISCLAIMER,
        "summary": summary,
        "cases": fake_results,
    }
    encoded = json.dumps(payload, sort_keys=True)
    assert "NOT a proof" in encoded and "gomaxprocs=1,cpu=2" in encoded

    print("P0-SCHEDULER-STRESS SELF-TEST OK (no subprocesses, no filesystem writes)")


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run P0 tests across GOMAXPROCS/-cpu matrices with -race -shuffle=on. "
            "Scheduler variation/stress only; not proof/model checking/sign-off."
        )
    )
    parser.add_argument(
        "--repo-root",
        default="",
        help="repository root (default: repo containing this script)",
    )
    parser.add_argument(
        "--count",
        type=positive_int,
        default=DEFAULT_COUNT,
        help=f"-count value passed to go test (positive int, default {DEFAULT_COUNT})",
    )
    parser.add_argument(
        "--timeout",
        type=positive_int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=(
            "per-case timeout in seconds (positive int, "
            f"default {DEFAULT_TIMEOUT_SECONDS})"
        ),
    )
    parser.add_argument(
        "--pattern",
        default=DEFAULT_PATTERN,
        help=f"go test -run pattern (default {DEFAULT_PATTERN!r})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print planned commands only; do not execute or write reports",
    )
    parser.add_argument(
        "--report",
        default="",
        metavar="PATH",
        help="optional path for JSON summary (written only on real runs)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run pure built-in checks and exit (no process or filesystem writes)",
    )
    return parser.parse_args(list(argv))


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if args.self_test:
        self_test()
        return 0

    try:
        validate_pattern(args.pattern)
    except ValidationError as exc:
        print(f"P0-SCHEDULER-STRESS ERROR: {exc}", file=sys.stderr)
        return 2

    root = (
        Path(args.repo_root).expanduser().resolve()
        if args.repo_root
        else Path(__file__).resolve().parents[2]
    )
    if not root.is_dir():
        print(f"P0-SCHEDULER-STRESS ERROR: repo root not found: {root}", file=sys.stderr)
        return 2

    base_env = dict(os.environ)
    cases = build_cases(args.count, args.pattern, base_env=base_env)

    if args.dry_run:
        for case in cases:
            print(case["command"])
        return 0

    print(f"NOTE: {DISCLAIMER}")
    print(
        f"INFO: repo_root={root} count={args.count} timeout={args.timeout}s "
        f"pattern={args.pattern!r} cases={len(cases)}"
    )

    if not (root / PACKAGE.lstrip("./")).is_dir():
        print(
            f"P0-SCHEDULER-STRESS ERROR: package directory not found: {root / 'connect'}",
            file=sys.stderr,
        )
        return 2

    started_at = _dt.datetime.now(_dt.timezone.utc).isoformat()
    results: List[Dict[str, Any]] = []
    for case in cases:
        print(f"RUN: {case['command']}", flush=True)
        result = run_case(case, root, args.timeout)
        results.append(result)
        print(
            f"  -> rc={result['returncode']} status={result['status']} "
            f"duration={result['duration_seconds']:.3f}s",
            flush=True,
        )
        if result["returncode"] != 0:
            if result["output_tail"]:
                print("  output tail:")
                for line in result["output_tail"].splitlines():
                    print(f"    {line}")
    finished_at = _dt.datetime.now(_dt.timezone.utc).isoformat()

    print("")
    print("SUMMARY (local command results only; not proof or sign-off):")
    print_table(results)
    summary = summarize(results)
    print(
        "TOTAL={total} EXIT0={exit_zero_cases} "
        "FAILED_OR_TIMED_OUT={failed_or_timed_out_cases} "
        "TIMED_OUT={timed_out_cases}".format(**summary)
    )

    if args.report:
        payload = {
            "tool": "p0_scheduler_stress.py",
            "disclaimer": DISCLAIMER,
            "started_at": started_at,
            "finished_at": finished_at,
            "environment": make_environment(root, args),
            "summary": summary,
            "cases": [
                {
                    "name": r["name"],
                    "gomaxprocs": r["gomaxprocs"],
                    "cpu": r["cpu"],
                    "argv": r["argv"],
                    "command": r["command"],
                    "env_overrides": r["env_overrides"],
                    "returncode": r["returncode"],
                    "timed_out": r["timed_out"],
                    "duration_seconds": r["duration_seconds"],
                    "status": r["status"],
                    "output_tail": r["output_tail"],
                    "output_truncated": r["output_truncated"],
                }
                for r in results
            ],
        }
        report_path = Path(args.report).expanduser()
        try:
            write_report(report_path, payload)
        except OSError as exc:
            print(
                f"P0-SCHEDULER-STRESS ERROR: failed to write report {report_path}: {exc}",
                file=sys.stderr,
            )
            return 2
        print(f"REPORT: {report_path}")

    return 0 if summary["all_cases_exit_zero"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
