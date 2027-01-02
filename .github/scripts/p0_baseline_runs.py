#!/usr/bin/env python3
"""Multi-round P0 baseline runner harness for the remaining "10 rounds / 50k /
TLS" evidence gap.

This is a repository-side orchestration aid only. It drives the existing
`.github/scripts/run_perf_gate.py` once per round with explicit targets,
config, and per-round output subdirectory, and optionally drives
`.github/scripts/run_slow_consumer_matrix.py` once or per round. It records
the exact argv, exit code, timeout state, and duration of every command and
aggregates a local summary JSON.

IMPORTANT BOUNDARIES:
  - Default mode is `--dry-run`: it prints the full command plan and starts no
    processes and writes no files. `--execute` is required to actually run.
  - `--execute` requires an explicit `--output-dir`; the harness will not
    write into the repository by default. It refuses a non-empty output dir
    so it never overwrites or deletes existing artifacts.
  - Runs are local loopback only and are NOT external review, certification,
    or sign-off. This harness does NOT make P0 complete. The 10-round / 50k /
    TLS baseline remains expensive (potentially hours) and requires explicit
    `--execute` plus real archived/sanitized artifacts via
    `.github/scripts/p0_baseline_archive.py` and subsequent review/sign-off.
  - Commands are executed as argv lists (no shell). Each command has a
    bounded timeout and on POSIX the child process group is killed on timeout.
  - `--tls` is passed through to `run_perf_gate.py` only when requested. The
    harness detects whether the gate script currently defines an argparse
    `--tls` flag and records that detection; if unsupported it still passes
    the flag through and lets the gate report the error, rather than silently
    running a non-TLS plan.

Usage:
  python3 .github/scripts/p0_baseline_runs.py --self-test
  python3 .github/scripts/p0_baseline_runs.py --rounds 10 --targets 10000,20000 --dry-run
  python3 .github/scripts/p0_baseline_runs.py --rounds 10 --targets 10000,20000 \
      --output-dir /tmp/p0-baseline --execute
  python3 .github/scripts/p0_baseline_runs.py --rounds 10 --targets 10000,20000 \
      --output-dir /tmp/p0-baseline --slow-matrix once --execute \
      --report /tmp/p0-baseline-summary.json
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
from typing import Any, Dict, List, Optional, Sequence, Tuple

DEFAULT_ROUNDS = 10
DEFAULT_TARGETS = "10000,20000"
DEFAULT_CONFIG = "example/config.json"
DEFAULT_TIMEOUT_SECONDS = 7200
MAX_TIMEOUT_SECONDS = 86400
MAX_ROUNDS = 1000
OUTPUT_TAIL_CHARS = 4000
DEFAULT_GATE_SCRIPT = ".github/scripts/run_perf_gate.py"
DEFAULT_SLOW_MATRIX_SCRIPT = ".github/scripts/run_slow_consumer_matrix.py"
OUTPUT_DIR_PLACEHOLDER = "<OUTPUT_DIR>"

DISCLAIMER = (
    "Local loopback command orchestration only; NOT external review, "
    "certification, or sign-off. This harness does not by itself complete P0."
)
DISCLAIMERS = [
    DISCLAIMER,
    "50k/10-round/TLS baseline runs are expensive (potentially hours) and "
    "require explicit --execute; default is dry-run with no processes/writes.",
    "Real results must be archived/sanitized via .github/scripts/"
    "p0_baseline_archive.py before being referenced as repository artifacts.",
    "A dry-run plan or an exit-zero local run is not external sign-off and "
    "does not close the P0 evidence gap by itself.",
]

TL_ARG_RE = re.compile(r"add_argument\s*\([^)]*['\"]--tls['\"]", re.DOTALL)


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


def parse_targets(raw: str) -> List[int]:
    """Parse a comma-separated list of distinct positive integer targets."""
    targets: List[int] = []
    for token in str(raw).split(","):
        token = token.strip()
        if not token:
            continue
        if not re.fullmatch(r"[0-9]+", token):
            raise ValidationError(
                f"--targets: invalid positive integer {token!r} in {raw!r}"
            )
        value = int(token, 10)
        if value <= 0:
            raise ValidationError(f"--targets: values must be positive, got {value}")
        if value in targets:
            raise ValidationError(f"--targets: duplicate value {value}")
        targets.append(value)
    if not targets:
        raise ValidationError("--targets: must not be empty")
    return targets


def resolve_under_repo(value: str, repo_root: Path) -> Path:
    p = Path(value).expanduser()
    if not p.is_absolute():
        p = repo_root / p
    return p.resolve()


def check_safe_output_dir(path: Path, repo_root: Path) -> None:
    """Reject obviously dangerous output roots; never touches the filesystem."""
    if path == Path(path.anchor):
        raise ValidationError(f"--output-dir must not be a filesystem root: {path}")
    if path == repo_root or path in repo_root.parents:
        raise ValidationError(
            f"--output-dir must not be the repo root or an ancestor of it: {path}"
        )
    if str(path) == "":
        raise ValidationError("--output-dir must not be empty")


def tls_support_from_text(text: str) -> bool:
    return bool(TL_ARG_RE.search(text))


def gate_supports_tls(script_path: Path) -> bool:
    try:
        text = script_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    return tls_support_from_text(text)


def build_gate_argv(
    repo_root: Path,
    gate_script: Path,
    targets: str,
    config: str,
    output_dir: str,
    go_bin: str,
    loadtest_bin: str,
    tls: bool,
    skip_pool4: bool = False,
) -> List[str]:
    argv = [
        sys.executable,
        str(gate_script),
        "--repo-root",
        str(repo_root),
        "--targets",
        targets,
        "--config",
        config,
        "--output-dir",
        output_dir,
        "--skip-slow-matrix",
    ]
    if go_bin:
        argv += ["--go-bin", go_bin]
    if loadtest_bin:
        argv += ["--loadtest-bin", loadtest_bin]
    if tls:
        argv.append("--tls")
    if skip_pool4:
        argv.append("--skip-pool4")
    return argv


def build_slow_matrix_argv(
    repo_root: Path,
    slow_script: Path,
    output_dir: str,
    max_target: int,
    slow_matrix_config: str,
    loadtest_bin: str,
) -> List[str]:
    argv = [
        sys.executable,
        str(slow_script),
        "--repo-root",
        str(repo_root),
        "--profile",
        "performance",
        "--clients",
        str(max_target),
        "--stages",
        str(max_target),
        "--output-dir",
        output_dir,
    ]
    if slow_matrix_config:
        argv += ["--config", slow_matrix_config]
    if loadtest_bin:
        argv += ["--loadtest-bin", loadtest_bin]
    return argv


def join_output_dir(base: str, *parts: str) -> str:
    if base == OUTPUT_DIR_PLACEHOLDER:
        return "/".join([base, *parts])
    return str(Path(base).joinpath(*parts))


def build_plan(
    args: argparse.Namespace,
    repo_root: Path,
    output_label: str,
    gate_script: Path,
    slow_script: Path,
    targets: List[int],
) -> List[Dict[str, Any]]:
    steps: List[Dict[str, Any]] = []
    max_target = max(targets)

    def add_step(
        round_no: Optional[int],
        kind: str,
        step_id: str,
        output_dir: str,
        argv: List[str],
    ) -> None:
        steps.append(
            {
                "round": round_no,
                "kind": kind,
                "id": step_id,
                "output_dir": output_dir,
                "argv": argv,
                "command": shlex.join(argv),
            }
        )

    for round_no in range(1, args.rounds + 1):
        round_dir = join_output_dir(output_label, f"round-{round_no:02d}")
        argv = build_gate_argv(
            repo_root=repo_root,
            gate_script=gate_script,
            targets=args.targets,
            config=args.config,
            output_dir=round_dir,
            go_bin=args.go_bin,
            loadtest_bin=args.loadtest_bin,
            tls=args.tls,
            skip_pool4=getattr(args, "skip_pool4", False),
        )
        add_step(
            round_no,
            "perf_gate",
            f"round-{round_no:02d}-perf-gate",
            round_dir,
            argv,
        )
        if args.slow_matrix == "per-round":
            slow_dir = join_output_dir(round_dir, "slow-matrix")
            slow_argv = build_slow_matrix_argv(
                repo_root=repo_root,
                slow_script=slow_script,
                output_dir=slow_dir,
                max_target=max_target,
                slow_matrix_config=args.slow_matrix_config,
                loadtest_bin=args.loadtest_bin,
            )
            add_step(
                round_no,
                "slow_matrix",
                f"round-{round_no:02d}-slow-matrix",
                slow_dir,
                slow_argv,
            )

    if args.slow_matrix == "once":
        slow_dir = join_output_dir(output_label, "slow-matrix")
        slow_argv = build_slow_matrix_argv(
            repo_root=repo_root,
            slow_script=slow_script,
            output_dir=slow_dir,
            max_target=max_target,
            slow_matrix_config=args.slow_matrix_config,
            loadtest_bin=args.loadtest_bin,
        )
        add_step(None, "slow_matrix", "slow-matrix-once", slow_dir, slow_argv)

    return steps


def tail_text(data: bytes, limit: int = OUTPUT_TAIL_CHARS) -> Tuple[str, bool]:
    text = data.decode("utf-8", errors="replace")
    if len(text) <= limit:
        return text, False
    return text[-limit:], True


def summarize_results(
    plan: Sequence[Dict[str, Any]], results: Sequence[Dict[str, Any]]
) -> Dict[str, Any]:
    exit_zero = sum(
        1 for r in results if r["returncode"] == 0 and not r["timed_out"]
    )
    timed_out = sum(1 for r in results if r["timed_out"])
    failed = len(results) - exit_zero
    gate_rounds = sorted(
        {
            s["round"]
            for s in plan
            if s["kind"] == "perf_gate" and s["round"] is not None
        }
    )
    gate_exit_zero_rounds = sorted(
        {
            r["round"]
            for r in results
            if r["kind"] == "perf_gate"
            and r["round"] is not None
            and r["returncode"] == 0
            and not r["timed_out"]
        }
    )
    return {
        "total_commands_planned": len(plan),
        "total_commands_run": len(results),
        "exit_zero_commands": exit_zero,
        "failed_commands": failed,
        "timed_out_commands": timed_out,
        "all_commands_exit_zero": failed == 0 and len(results) == len(plan),
        "rounds_planned": len(gate_rounds),
        "rounds_gate_exit_zero": len(gate_exit_zero_rounds),
        "total_duration_seconds": round(
            sum(float(r["duration_seconds"]) for r in results), 3
        ),
    }


def run_command(
    step: Dict[str, Any],
    cwd: Path,
    timeout_seconds: int,
    log_path: Optional[Path],
) -> Dict[str, Any]:
    started = _dt.datetime.now(_dt.timezone.utc)
    argv = list(step["argv"])
    timed_out = False
    returncode = 127
    status = "spawn-error"
    combined = b""

    log_file = None
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_file = log_path.open("wb")

    try:
        try:
            proc = subprocess.Popen(
                argv,
                cwd=str(cwd),
                stdin=subprocess.DEVNULL,
                stdout=(log_file if log_file is not None else subprocess.PIPE),
                stderr=subprocess.STDOUT,
                start_new_session=(os.name == "posix"),
            )
        except OSError as exc:
            elapsed = (
                _dt.datetime.now(_dt.timezone.utc) - started
            ).total_seconds()
            combined = f"{type(exc).__name__}: {exc}\n".encode("utf-8")
            if log_file is not None:
                log_file.write(combined)
                log_file.flush()
            return {
                **{k: step[k] for k in ("round", "kind", "id", "output_dir", "argv", "command")},
                "returncode": 127,
                "timed_out": False,
                "duration_seconds": round(elapsed, 3),
                "status": "spawn-error",
                "log_path": str(log_path) if log_path is not None else None,
                "output_tail": combined.decode("utf-8", errors="replace"),
                "output_truncated": False,
            }

        try:
            if log_file is not None:
                proc.wait(timeout=timeout_seconds)
            else:
                combined, _ = proc.communicate(timeout=timeout_seconds)
            returncode = proc.returncode if proc.returncode is not None else 1
        except subprocess.TimeoutExpired:
            timed_out = True
            returncode = 124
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
                if log_file is not None:
                    proc.wait(timeout=10)
                else:
                    rest, _ = proc.communicate(timeout=10)
                    combined += rest or b""
            except (subprocess.TimeoutExpired, OSError):
                pass
    finally:
        if log_file is not None:
            log_file.close()

    if log_file is not None and log_path is not None:
        try:
            data = log_path.read_bytes()
        except OSError:
            data = b""
        output_tail, truncated = tail_text(data)
    else:
        output_tail, truncated = tail_text(combined)

    elapsed = (_dt.datetime.now(_dt.timezone.utc) - started).total_seconds()
    if timed_out:
        status = "timeout"
    elif returncode == 0:
        status = "exit0"
    else:
        status = f"exit{returncode}"

    return {
        **{k: step[k] for k in ("round", "kind", "id", "output_dir", "argv", "command")},
        "returncode": returncode,
        "timed_out": timed_out,
        "duration_seconds": round(elapsed, 3),
        "status": status,
        "log_path": str(log_path) if log_path is not None else None,
        "output_tail": output_tail,
        "output_truncated": truncated,
    }


def build_payload(
    args: argparse.Namespace,
    repo_root: Path,
    plan: Sequence[Dict[str, Any]],
    results: Sequence[Dict[str, Any]],
    targets: List[int],
    tls_supported: bool,
    started_at: str,
    finished_at: str,
    mode: str,
) -> Dict[str, Any]:
    tls_notes: List[str] = []
    if args.tls and not tls_supported:
        tls_notes.append(
            "run_perf_gate.py does not appear to define an argparse --tls flag; "
            "flag still passed through (gate will likely reject it) rather than "
            "silently running non-TLS"
        )
    if args.tls and args.slow_matrix != "none":
        tls_notes.append(
            "run_slow_consumer_matrix.py has no --tls flag in this harness; "
            "standalone slow-matrix runs are non-TLS even when --tls is requested"
        )
    return {
        "tool": "p0_baseline_runs.py",
        "schema_version": 1,
        "mode": mode,
        "generated_at": finished_at,
        "started_at": started_at,
        "finished_at": finished_at,
        "disclaimer": DISCLAIMER,
        "disclaimers": list(DISCLAIMERS),
        "p0_completion_claimed": False,
        "environment": {
            "repo_root": str(repo_root),
            "platform": platform.platform(),
            "python_version": sys.version.split()[0],
        },
        "parameters": {
            "rounds": args.rounds,
            "targets": targets,
            "config": args.config,
            "output_dir": str(args.output_dir) if args.output_dir else "",
            "slow_matrix": args.slow_matrix,
            "slow_matrix_config": args.slow_matrix_config,
            "tls": bool(args.tls),
            "timeout_seconds": args.timeout,
            "go_bin": args.go_bin,
            "loadtest_bin": args.loadtest_bin,
            "fail_fast": bool(args.fail_fast),
        },
        "tls_detection": {
            "requested": bool(args.tls),
            "supported_by_run_perf_gate": tls_supported,
            "passed_through": bool(args.tls),
            "note": (
                "--tls was not requested"
                if not args.tls
                else (
                    "run_perf_gate.py appears to define an argparse --tls flag; "
                    "flag passed through"
                    if tls_supported
                    else "run_perf_gate.py does not appear to define an argparse "
                    "--tls flag; flag still passed through (gate will likely "
                    "reject it) rather than silently running non-TLS"
                )
            ),
            "notes": tls_notes,
        },
        "plan": list(plan),
        "results": list(results),
        "summary": summarize_results(plan, results),
    }


def write_json(path: Path, payload: Dict[str, Any]) -> None:
    if path.parent and str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def print_plan(
    args: argparse.Namespace,
    repo_root: Path,
    output_label: str,
    plan: Sequence[Dict[str, Any]],
    targets: List[int],
    tls_supported: bool,
) -> None:
    print("P0-BASELINE-RUNS DRY-RUN: no processes started and no files written")
    print(f"NOTE: {DISCLAIMER}")
    print(
        "NOTE: 50k/10-round/TLS runs are expensive and require explicit "
        "--execute; this harness does not by itself make P0 complete."
    )
    print(f"repo_root: {repo_root}")
    print(
        "output_dir: "
        + (
            output_label
            if output_label != OUTPUT_DIR_PLACEHOLDER
            else f"{OUTPUT_DIR_PLACEHOLDER} (required with --execute)"
        )
    )
    print(f"rounds: {args.rounds}")
    print(f"targets: {targets}")
    print(f"config: {args.config}")
    print(f"slow_matrix: {args.slow_matrix}")
    print(f"tls_requested: {bool(args.tls)}")
    print(f"tls_supported_by_run_perf_gate: {tls_supported}")
    if args.tls and not tls_supported:
        print(
            "WARNING: --tls requested but run_perf_gate.py does not appear to "
            "define an argparse --tls flag; the flag is passed through so the "
            "gate reports the error instead of silently running non-TLS."
        )
    if args.tls and args.slow_matrix != "none":
        print(
            "WARNING: --tls requested with --slow-matrix; "
            "run_slow_consumer_matrix.py has no --tls flag, so standalone "
            "slow-matrix steps are non-TLS."
        )
    print(f"timeout_seconds_per_command: {args.timeout}")
    print(f"command plan ({len(plan)} commands):")
    for step in plan:
        round_label = (
            f"round-{step['round']:02d}" if step["round"] is not None else "post"
        )
        print("")
        print(f"[{round_label} {step['kind']}] {step['id']}")
        print(f"  output_dir: {step['output_dir']}")
        print(f"  cmd: {step['command']}")
    print("")
    print(
        "NOTE: real results must be archived/sanitized via "
        ".github/scripts/p0_baseline_archive.py; local loopback only, no "
        "external sign-off."
    )
    if args.report:
        print("NOTE: --report is not written in dry-run mode.")


def self_test() -> None:
    """Pure in-memory checks: no subprocesses and no filesystem writes."""
    # Positive integer parsing.
    assert positive_int("1") == 1
    assert positive_int("10") == 10
    for bad in ("0", "-1", "+2", "1.5", "abc", "", " 0"):
        try:
            positive_int(bad)
        except argparse.ArgumentTypeError:
            pass
        else:
            raise AssertionError(f"positive_int accepted invalid value {bad!r}")

    # Targets parsing.
    assert parse_targets(DEFAULT_TARGETS) == [10000, 20000]
    assert parse_targets("100, 200,300") == [100, 200, 300]
    for bad in ("", ",", "0", "-1", "10,abc", "100,100", "1.5"):
        try:
            parse_targets(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"parse_targets accepted invalid value {bad!r}")

    # TLS argparse flag detection.
    assert tls_support_from_text('parser.add_argument("--tls", action="store_true")')
    assert tls_support_from_text("parser.add_argument(\n    '--tls',\n)")
    assert not tls_support_from_text(
        'for forbidden in ("-tls", "-mtls", "-sni"):\n    pass'
    )
    assert not tls_support_from_text("# --tls mentioned only in a comment\n")

    # Output-dir safety checks (no filesystem access).
    repo = Path("/data/code/git/ws")
    for bad in (Path("/"), repo, repo.parent):
        try:
            check_safe_output_dir(bad, repo)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"check_safe_output_dir accepted {bad}")
    check_safe_output_dir(Path("/tmp/p0-baseline-runs"), repo)

    # Command plan generation: default 10 rounds, no slow matrix.
    args = argparse.Namespace(
        rounds=10,
        targets=DEFAULT_TARGETS,
        config=DEFAULT_CONFIG,
        output_dir="",
        slow_matrix="none",
        slow_matrix_config="",
        tls=False,
        timeout=DEFAULT_TIMEOUT_SECONDS,
        go_bin="go",
        loadtest_bin="",
        fail_fast=False,
    )
    targets = parse_targets(args.targets)
    gate_script = repo / DEFAULT_GATE_SCRIPT
    slow_script = repo / DEFAULT_SLOW_MATRIX_SCRIPT
    plan = build_plan(
        args, repo, "/tmp/p0-runs", gate_script, slow_script, targets
    )
    assert len(plan) == 10, len(plan)
    assert all(s["kind"] == "perf_gate" for s in plan)
    assert [s["round"] for s in plan] == list(range(1, 11))
    for idx, step in enumerate(plan, start=1):
        argv = step["argv"]
        assert argv[0] == sys.executable
        assert argv[1] == str(gate_script)
        assert "--skip-slow-matrix" in argv
        assert "--tls" not in argv
        out_idx = argv.index("--output-dir")
        assert argv[out_idx + 1] == f"/tmp/p0-runs/round-{idx:02d}"
        tgt_idx = argv.index("--targets")
        assert argv[tgt_idx + 1] == DEFAULT_TARGETS
        cfg_idx = argv.index("--config")
        assert argv[cfg_idx + 1] == DEFAULT_CONFIG
        assert shlex.split(step["command"]) == argv

    # Slow matrix once / per-round.
    args_once = argparse.Namespace(**vars(args))
    args_once.slow_matrix = "once"
    plan_once = build_plan(
        args_once, repo, "/tmp/p0-runs", gate_script, slow_script, targets
    )
    assert len(plan_once) == 11
    assert plan_once[-1]["kind"] == "slow_matrix"
    assert plan_once[-1]["round"] is None
    assert plan_once[-1]["output_dir"] == "/tmp/p0-runs/slow-matrix"
    assert "--clients" in plan_once[-1]["argv"]
    assert plan_once[-1]["argv"][plan_once[-1]["argv"].index("--clients") + 1] == "20000"
    args_per = argparse.Namespace(**vars(args))
    args_per.slow_matrix = "per-round"
    plan_per = build_plan(
        args_per, repo, "/tmp/p0-runs", gate_script, slow_script, targets
    )
    assert len(plan_per) == 20
    assert sum(1 for s in plan_per if s["kind"] == "slow_matrix") == 10
    assert plan_per[1]["output_dir"] == "/tmp/p0-runs/round-01/slow-matrix"

    # TLS flag passed through when requested; no shell interpolation.
    args_tls = argparse.Namespace(**vars(args))
    args_tls.tls = True
    plan_tls = build_plan(
        args_tls, repo, "/tmp/p0-runs", gate_script, slow_script, targets
    )
    assert plan_tls[0]["argv"][-1] == "--tls"
    weird = argparse.Namespace(**vars(args_tls))
    weird.config = "config with space; rm -rf /"
    plan_weird = build_plan(
        weird, repo, "/tmp/p0-runs", gate_script, slow_script, targets
    )
    assert isinstance(plan_weird[0]["argv"], list)
    cfg_i = plan_weird[0]["argv"].index("--config")
    assert plan_weird[0]["argv"][cfg_i + 1] == weird.config
    assert shlex.split(plan_weird[0]["command"]) == plan_weird[0]["argv"]

    # Placeholder output label for dry-run without --output-dir.
    plan_ph = build_plan(
        args, repo, OUTPUT_DIR_PLACEHOLDER, gate_script, slow_script, targets
    )
    assert plan_ph[0]["output_dir"] == "<OUTPUT_DIR>/round-01"

    # Summary aggregation.
    fake_plan = [
        {"round": 1, "kind": "perf_gate"},
        {"round": 2, "kind": "perf_gate"},
        {"round": None, "kind": "slow_matrix"},
    ]
    fake_results = [
        {
            "round": 1,
            "kind": "perf_gate",
            "returncode": 0,
            "timed_out": False,
            "duration_seconds": 1.25,
        },
        {
            "round": 2,
            "kind": "perf_gate",
            "returncode": 124,
            "timed_out": True,
            "duration_seconds": 2.5,
        },
        {
            "round": None,
            "kind": "slow_matrix",
            "returncode": 1,
            "timed_out": False,
            "duration_seconds": 0.75,
        },
    ]
    summary = summarize_results(fake_plan, fake_results)
    assert summary["total_commands_planned"] == 3
    assert summary["total_commands_run"] == 3
    assert summary["exit_zero_commands"] == 1
    assert summary["failed_commands"] == 2
    assert summary["timed_out_commands"] == 1
    assert summary["all_commands_exit_zero"] is False
    assert summary["rounds_planned"] == 2
    assert summary["rounds_gate_exit_zero"] == 1
    assert summary["total_duration_seconds"] == 4.5

    # Payload disclaimers/no-completion claim.
    started = "2027-01-01T00:00:00+00:00"
    payload = build_payload(
        args, repo, fake_plan, fake_results, targets, False, started, started, "execute"
    )
    assert payload["p0_completion_claimed"] is False
    assert "not external" in payload["disclaimer"].lower() or "NOT external" in payload["disclaimer"]
    assert any("p0_baseline_archive.py" in d for d in payload["disclaimers"])
    assert payload["tls_detection"]["requested"] is False
    encoded = json.dumps(payload, sort_keys=True)
    assert "slow_matrix" in encoded and "notes" not in payload

    print("P0-BASELINE-RUNS SELF-TEST OK (no subprocesses, no filesystem writes)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--execute",
        action="store_true",
        help="actually run the planned commands (requires --output-dir); default is dry-run",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="print the full command plan only (default when --execute is absent)",
    )
    parser.add_argument(
        "--rounds",
        type=positive_int,
        default=DEFAULT_ROUNDS,
        help=f"number of independent rounds (positive int, default {DEFAULT_ROUNDS}, max {MAX_ROUNDS})",
    )
    parser.add_argument(
        "--targets",
        default=DEFAULT_TARGETS,
        help=f"comma-separated ramp targets (default {DEFAULT_TARGETS!r})",
    )
    parser.add_argument(
        "--config",
        default=DEFAULT_CONFIG,
        help=f"config passed to run_perf_gate.py (default {DEFAULT_CONFIG!r})",
    )
    parser.add_argument(
        "--output-dir",
        default="",
        help="explicit output root (required with --execute; relative paths resolve against repo root)",
    )
    parser.add_argument(
        "--slow-matrix",
        nargs="?",
        const="once",
        default="none",
        choices=("none", "once", "per-round"),
        help=(
            "slow consumer matrix: none (default; gate gets --skip-slow-matrix), "
            "once (after all rounds), or per-round (after each gate round)"
        ),
    )
    parser.add_argument(
        "--slow-matrix-config",
        default="",
        help="optional --config passed to run_slow_consumer_matrix.py (default: profile default)",
    )
    parser.add_argument(
        "--tls",
        action="store_true",
        help="request TLS mode; passed through to run_perf_gate.py --tls (flag support detected and recorded)",
    )
    parser.add_argument(
        "--skip-pool4",
        action="store_true",
        help="pass --skip-pool4 to run_perf_gate.py (default per-connection scenario only)",
    )
    parser.add_argument(
        "--timeout",
        type=positive_int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=(
            "per-command timeout in seconds (positive int, default "
            f"{DEFAULT_TIMEOUT_SECONDS}, max {MAX_TIMEOUT_SECONDS})"
        ),
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="stop after the first failed/timed-out command",
    )
    parser.add_argument(
        "--repo-root",
        default="",
        help="repository root (default: repo containing this script)",
    )
    parser.add_argument(
        "--go-bin",
        default="go",
        help="go executable passed to run_perf_gate.py (default: go)",
    )
    parser.add_argument(
        "--loadtest-bin",
        default="",
        help="existing loadtest binary passed through to gate/slow-matrix",
    )
    parser.add_argument(
        "--report",
        default="",
        metavar="PATH",
        help="optional path for aggregated JSON summary (written only with --execute)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run pure built-in checks and exit (no process or filesystem writes)",
    )
    return parser


def validate_args(args: argparse.Namespace, repo_root: Path) -> List[int]:
    if args.rounds > MAX_ROUNDS:
        raise ValidationError(f"--rounds must be <= {MAX_ROUNDS}, got {args.rounds}")
    if args.timeout > MAX_TIMEOUT_SECONDS:
        raise ValidationError(
            f"--timeout must be <= {MAX_TIMEOUT_SECONDS}, got {args.timeout}"
        )
    for name, value in (
        ("--config", args.config),
        ("--go-bin", args.go_bin),
        ("--loadtest-bin", args.loadtest_bin),
        ("--slow-matrix-config", args.slow_matrix_config),
        ("--report", args.report),
    ):
        if "\x00" in value:
            raise ValidationError(f"{name} must not contain NUL bytes")
    if not args.config.strip():
        raise ValidationError("--config must not be empty")
    if not args.go_bin.strip():
        raise ValidationError("--go-bin must not be empty")
    targets = parse_targets(args.targets)
    if args.execute and not args.output_dir.strip():
        raise ValidationError(
            "--execute requires an explicit --output-dir (refusing to write "
            "to the repository or default location)"
        )
    if args.output_dir and "\x00" in args.output_dir:
        raise ValidationError("--output-dir must not contain NUL bytes")
    if args.output_dir:
        out = resolve_under_repo(args.output_dir, repo_root)
        check_safe_output_dir(out, repo_root)
        if out.exists() and not out.is_dir():
            raise ValidationError(f"--output-dir exists and is not a directory: {out}")
        if args.execute and out.exists() and any(out.iterdir()):
            raise ValidationError(
                f"--output-dir must be empty or non-existent for --execute "
                f"(refusing to overwrite): {out}"
            )
    if args.report:
        report_path = resolve_under_repo(args.report, repo_root)
        if report_path.exists() and report_path.is_dir():
            raise ValidationError(f"--report is a directory: {report_path}")
    return targets


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        return 0

    repo_root = (
        Path(args.repo_root).expanduser().resolve()
        if args.repo_root
        else Path(__file__).resolve().parents[2]
    )
    if not repo_root.is_dir():
        print(f"P0-BASELINE-RUNS ERROR: repo root not found: {repo_root}", file=sys.stderr)
        return 2

    try:
        targets = validate_args(args, repo_root)
    except ValidationError as exc:
        print(f"P0-BASELINE-RUNS ERROR: {exc}", file=sys.stderr)
        return 2

    gate_script = repo_root / DEFAULT_GATE_SCRIPT
    slow_script = repo_root / DEFAULT_SLOW_MATRIX_SCRIPT
    if not gate_script.is_file():
        print(
            f"P0-BASELINE-RUNS ERROR: gate script not found: {gate_script}",
            file=sys.stderr,
        )
        return 2
    if args.slow_matrix != "none" and not slow_script.is_file():
        print(
            f"P0-BASELINE-RUNS ERROR: slow matrix script not found: {slow_script}",
            file=sys.stderr,
        )
        return 2

    if args.config and "\x00" not in args.config:
        config_path = resolve_under_repo(args.config, repo_root)
        if not config_path.is_file():
            print(
                f"P0-BASELINE-RUNS ERROR: config not found: {config_path}",
                file=sys.stderr,
            )
            return 2

    tls_supported = gate_supports_tls(gate_script)

    if args.output_dir:
        output_dir_resolved = resolve_under_repo(args.output_dir, repo_root)
        output_label = str(output_dir_resolved)
    else:
        output_dir_resolved = None
        output_label = OUTPUT_DIR_PLACEHOLDER

    plan = build_plan(
        args, repo_root, output_label, gate_script, slow_script, targets
    )

    if not args.execute:
        print_plan(args, repo_root, output_label, plan, targets, tls_supported)
        return 0

    assert output_dir_resolved is not None
    try:
        output_dir_resolved.mkdir(parents=True, exist_ok=True)
        logs_dir = output_dir_resolved / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(
            f"P0-BASELINE-RUNS ERROR: failed to create output dir "
            f"{output_dir_resolved}: {exc}",
            file=sys.stderr,
        )
        return 2

    started_at = _dt.datetime.now(_dt.timezone.utc).isoformat()
    print(f"NOTE: {DISCLAIMER}")
    print(
        "NOTE: 50k/10-round/TLS runs are expensive; this harness alone does not "
        "make P0 complete and yields local loopback artifacts only."
    )
    print(
        f"INFO: repo_root={repo_root} output_dir={output_dir_resolved} "
        f"rounds={args.rounds} targets={targets} slow_matrix={args.slow_matrix} "
        f"tls_requested={bool(args.tls)} tls_supported={tls_supported} "
        f"timeout={args.timeout}s commands={len(plan)}"
    )
    if args.tls and not tls_supported:
        print(
            "WARNING: --tls requested but run_perf_gate.py does not appear to "
            "define an argparse --tls flag; passing through so the gate reports "
            "the error instead of silently running non-TLS.",
            flush=True,
        )
    if args.tls and args.slow_matrix != "none":
        print(
            "WARNING: --tls requested with --slow-matrix; "
            "run_slow_consumer_matrix.py has no --tls flag, so standalone "
            "slow-matrix steps are non-TLS.",
            flush=True,
        )

    results: List[Dict[str, Any]] = []
    for step in plan:
        print(f"RUN [{step['id']}]: {step['command']}", flush=True)
        log_path = logs_dir / f"{step['id']}.log"
        result = run_command(step, repo_root, args.timeout, log_path)
        results.append(result)
        print(
            f"  -> rc={result['returncode']} status={result['status']} "
            f"duration={result['duration_seconds']:.3f}s "
            f"log={result['log_path']}",
            flush=True,
        )
        if result["returncode"] != 0 or result["timed_out"]:
            if result["output_tail"]:
                print("  output tail:")
                for line in result["output_tail"].splitlines():
                    print(f"    {line}")
            if args.fail_fast:
                print("STOP: --fail-fast after failed command", flush=True)
                break

    finished_at = _dt.datetime.now(_dt.timezone.utc).isoformat()
    payload = build_payload(
        args,
        repo_root,
        plan,
        results,
        targets,
        tls_supported,
        started_at,
        finished_at,
        "execute",
    )
    summary_path = output_dir_resolved / "summary.json"
    try:
        write_json(summary_path, payload)
    except OSError as exc:
        print(
            f"P0-BASELINE-RUNS ERROR: failed to write summary {summary_path}: {exc}",
            file=sys.stderr,
        )
        return 2
    print(f"SUMMARY: {summary_path}")
    if args.report:
        report_path = resolve_under_repo(args.report, repo_root)
        if report_path.resolve() != summary_path.resolve():
            try:
                write_json(report_path, payload)
            except OSError as exc:
                print(
                    f"P0-BASELINE-RUNS ERROR: failed to write report "
                    f"{report_path}: {exc}",
                    file=sys.stderr,
                )
                return 2
            print(f"REPORT: {report_path}")

    summary = payload["summary"]
    print(
        "TOTAL={total_commands_run}/{total_commands_planned} "
        "EXIT0={exit_zero_commands} FAILED={failed_commands} "
        "TIMED_OUT={timed_out_commands} "
        "ROUNDS_OK={rounds_gate_exit_zero}/{rounds_planned}".format(**summary)
    )
    print(f"NOTE: {DISCLAIMER}")
    return 0 if summary["all_commands_exit_zero"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
