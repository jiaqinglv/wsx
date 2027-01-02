#!/usr/bin/env python3
"""Execute and archive the pinned P0 hard-gate commands.

This is a repository-side local execution/archiving helper only. It runs the
pinned P0 hard-gate commands and the P0 script self-tests as explicit argv
lists, records only the actual local return code/timeout and bounded
stdout/stderr excerpts, and writes a compact archive directory containing:

  summary.json      actual argv/rc/status/duration/UTC times/environment
  logs/             one stdout and stderr log per command
  manifest.sha256   sha256 checksums for summary.json and logs/

IMPORTANT BOUNDARIES:
  - Default mode is --dry-run: it prints the full command plan, starts no
    processes, and writes no files. --execute --output-dir DIR is required for
    a real run.
  - The output directory must be explicit, empty (or non-existent), and not a
    dangerous/system directory, the repository root/ancestor, or inside .git.
  - Commands run without a shell (argv lists only), with a bounded per-command
    timeout; on POSIX the child process group is killed on timeout.
  - Recorded status is only a factual classification of the actual local
    command result. This archive is NOT external review, certification, or
    sign-off and does NOT by itself claim P0 completion or B16/B21/B22 closure.
  - Absolute repository/output paths are sanitized in summary/log contents
    where possible; secrets/credentials still must not be produced by commands.

Usage:
  python3 .github/scripts/p0_hard_gate_archive.py --self-test
  python3 .github/scripts/p0_hard_gate_archive.py --dry-run
  python3 .github/scripts/p0_hard_gate_archive.py --execute \
      --output-dir /tmp/p0-hard-gate-archive
  python3 .github/scripts/p0_hard_gate_archive.py --execute \
      --output-dir /tmp/p0-hard-gate-archive --full-logs
  python3 .github/scripts/p0_hard_gate_archive.py --execute \
      --output-dir /tmp/p0-hard-gate-archive \
      --only go-build,run-perf-gate-self-test
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import platform
import re
import shlex
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

TOOL_NAME = "p0_hard_gate_archive.py"
SCHEMA_VERSION = 1
DEFAULT_TIMEOUT_SECONDS = 3600
MAX_TIMEOUT_SECONDS = 86400
DEFAULT_MAX_OUTPUT_CHARS = 4000
MAX_OUTPUT_CHARS_ALLOWED = 1000000
OUTPUT_DIR_PLACEHOLDER = "<OUTPUT_DIR>"

DISCLAIMER = (
    "Local execution record of pinned P0 hard-gate commands only; each "
    "command status reflects only its actual local return code/timeout. This "
    "archive is NOT external review, certification, or sign-off and does NOT "
    "by itself close B16/B21/B22 or claim P0 completion."
)
DISCLAIMERS = [
    DISCLAIMER,
    "Command status is a factual classification (passed/failed/timeout/"
    "spawn-error) of the actual local run; no external review or sign-off is "
    "claimed.",
    "Dry-run mode starts no processes and writes no files; --execute with an "
    "explicit empty --output-dir is required to produce artifacts.",
    "Absolute repository/output paths are sanitized in summary and log "
    "contents where possible; secrets/credentials must not be present.",
]
CLAIM_SCOPE = (
    "Per-command status reflects only the actual local return code/timeout "
    "recorded in this archive; no interpretation, sign-off, or closure claim "
    "beyond those observed results is made."
)

# Exact pinned P0 hard-gate commands plus all P0 script self-tests.
# Each entry is executed as an argv list without shell interpretation.
COMMAND_DEFS: Tuple[Dict[str, Any], ...] = (
    {
        "id": "go-build",
        "kind": "hard_gate",
        "argv": ["go", "build", "./..."],
    },
    {
        "id": "go-vet",
        "kind": "hard_gate",
        "argv": ["go", "vet", "./..."],
    },
    {
        "id": "go-test",
        "kind": "hard_gate",
        "argv": ["go", "test", "-count=1", "./..."],
    },
    {
        "id": "go-test-race-shuffle",
        "kind": "hard_gate",
        "argv": ["go", "test", "-race", "-shuffle=on", "./..."],
    },
    {
        "id": "go-test-faultinject-race",
        "kind": "hard_gate",
        "argv": ["go", "test", "-tags", "ws_faultinject", "-race", "./..."],
    },
    {
        "id": "releasecheck",
        "kind": "hard_gate",
        "argv": ["go", "run", "scripts/releasecheck/main.go"],
    },
    {
        "id": "lockgraph-check",
        "kind": "hard_gate",
        "argv": [
            "go",
            "run",
            "scripts/lockgraph/main.go",
            "-check",
            "-baseline",
            "docs/design/lock_graph.json",
        ],
    },
    {
        "id": "run-perf-gate-self-test",
        "kind": "hard_gate",
        "argv": ["python3", ".github/scripts/run_perf_gate.py", "--self-test"],
    },
    {
        "id": "p0-matrix-check-self-test",
        "kind": "self_test",
        "argv": ["python3", ".github/scripts/p0_matrix_check.py", "--self-test"],
    },
    {
        "id": "p0-threshold-packet-check-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_threshold_packet_check.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-baseline-manifest-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_baseline_manifest.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-baseline-archive-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_baseline_archive.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-baseline-runs-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_baseline_runs.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-network-fault-harness-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_network_fault_harness.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-scheduler-stress-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_scheduler_stress.py",
            "--self-test",
        ],
    },
    {
        "id": "p0-p4-readiness-self-test",
        "kind": "self_test",
        "argv": [
            "python3",
            ".github/scripts/p0_p4_readiness.py",
            "--self-test",
        ],
    },
)

RELEVANT_ENV = (
    "GOOS",
    "GOARCH",
    "GOMAXPROCS",
    "GOFLAGS",
    "GOTOOLCHAIN",
    "CGO_ENABLED",
    "GOGC",
    "GOMEMLIMIT",
)

DANGEROUS_OUTPUT_DIRS = (
    Path("/"),
    Path("/bin"),
    Path("/boot"),
    Path("/dev"),
    Path("/etc"),
    Path("/home"),
    Path("/lib"),
    Path("/lib32"),
    Path("/lib64"),
    Path("/media"),
    Path("/mnt"),
    Path("/opt"),
    Path("/proc"),
    Path("/root"),
    Path("/run"),
    Path("/sbin"),
    Path("/srv"),
    Path("/sys"),
    Path("/tmp"),
    Path("/usr"),
    Path("/var"),
)

TMP_PATH_RE = re.compile(r"/tmp/[A-Za-z0-9._@%+/\-]+")


class ValidationError(ValueError):
    """Raised for invalid or unsafe user-supplied arguments."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def positive_int(raw: str) -> int:
    """Argparse type: require a positive base-10 integer (no sign tricks)."""
    text = str(raw).strip()
    if not re.fullmatch(r"[0-9]+", text):
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {raw!r}")
    value = int(text, 10)
    if value <= 0:
        raise argparse.ArgumentTypeError(f"expected a positive integer, got {raw!r}")
    return value


def format_utc(moment: _dt.datetime) -> str:
    return moment.astimezone(_dt.timezone.utc).isoformat().replace("+00:00", "Z")


def utc_now() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc)


def resolve_under_repo(value: str, repo_root: Path) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = repo_root / path
    return path.resolve()


def check_safe_output_dir(path: Path, repo_root: Path) -> None:
    """Reject obviously dangerous output roots; never touches the filesystem."""
    if path == Path(path.anchor):
        raise ValidationError(f"--output-dir must not be a filesystem root: {path}")
    if path == repo_root or path in repo_root.parents:
        raise ValidationError(
            f"--output-dir must not be the repo root or an ancestor of it: {path}"
        )
    if path in DANGEROUS_OUTPUT_DIRS:
        raise ValidationError(f"--output-dir is a dangerous system directory: {path}")
    if ".git" in path.parts:
        raise ValidationError(f"--output-dir must not be inside .git: {path}")
    try:
        home = Path.home()
    except RuntimeError:
        home = None
    if home is not None and path == home:
        raise ValidationError(f"--output-dir must not be the home directory: {path}")
    if str(path) == "":
        raise ValidationError("--output-dir must not be empty")


def parse_selection(raw: str) -> Optional[List[str]]:
    if not raw.strip():
        return None
    tokens: List[str] = []
    known = {entry["id"] for entry in COMMAND_DEFS}
    for token in raw.split(","):
        token = token.strip()
        if not token:
            raise ValidationError(f"--only contains an empty command id: {raw!r}")
        if token not in known:
            raise ValidationError(f"--only: unknown command id {token!r}")
        if token in tokens:
            raise ValidationError(f"--only: duplicate command id {token!r}")
        tokens.append(token)
    return tokens


def build_plan(
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    selected: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    selected_set = set(selected) if selected is not None else None
    plan: List[Dict[str, Any]] = []
    for definition in COMMAND_DEFS:
        if selected_set is not None and definition["id"] not in selected_set:
            continue
        argv = list(definition["argv"])
        plan.append(
            {
                "id": definition["id"],
                "kind": definition["kind"],
                "argv": argv,
                "command": shlex.join(argv),
                "timeout_seconds": timeout_seconds,
            }
        )
    return plan


def plan_counts(plan: Sequence[Dict[str, Any]]) -> Dict[str, int]:
    hard_gate = sum(1 for step in plan if step.get("kind") == "hard_gate")
    self_test = sum(1 for step in plan if step.get("kind") == "self_test")
    return {
        "commands_total": len(plan),
        "hard_gate_commands": hard_gate,
        "self_test_commands": self_test,
    }


def classify_command(
    returncode: Optional[int],
    timed_out: bool,
    spawn_error: Optional[str] = None,
) -> str:
    if timed_out:
        return "timeout"
    if spawn_error is not None or returncode is None:
        return "spawn-error"
    if returncode == 0:
        return "passed"
    return "failed"


def truncate_output(text: str, limit: int) -> Tuple[str, bool]:
    if limit <= 0:
        return "", bool(text)
    if len(text) <= limit:
        return text, False
    marker = "\n... [truncated] ...\n"
    if limit <= len(marker):
        return text[:limit], True
    remaining = limit - len(marker)
    head = remaining // 2
    tail = remaining - head
    out = text[:head] + marker + (text[-tail:] if tail > 0 else "")
    return out, True


def summarize_results(
    plan: Sequence[Dict[str, Any]], results: Sequence[Dict[str, Any]]
) -> Dict[str, Any]:
    def count_status(status: str) -> int:
        return sum(1 for r in results if r.get("status") == status)

    passed = sum(
        1
        for r in results
        if r.get("status") == "passed"
        and r.get("returncode") == 0
        and not r.get("timed_out")
    )
    timed_out = sum(1 for r in results if r.get("timed_out") or r.get("status") == "timeout")
    spawn_errors = count_status("spawn-error")
    failed = len(results) - passed

    def kind_counts(kind: str) -> Tuple[int, int, int]:
        planned = sum(1 for step in plan if step.get("kind") == kind)
        run = sum(1 for r in results if r.get("kind") == kind)
        ok = sum(
            1
            for r in results
            if r.get("kind") == kind
            and r.get("status") == "passed"
            and r.get("returncode") == 0
            and not r.get("timed_out")
        )
        return planned, run, ok

    hg_planned, hg_run, hg_ok = kind_counts("hard_gate")
    st_planned, st_run, st_ok = kind_counts("self_test")
    all_passed = len(results) == len(plan) and passed == len(plan) and len(plan) > 0
    return {
        "total_commands_planned": len(plan),
        "total_commands_run": len(results),
        "passed_commands": passed,
        "failed_commands": failed,
        "timed_out_commands": timed_out,
        "spawn_error_commands": spawn_errors,
        "all_commands_passed": all_passed,
        "all_commands_exit_zero": all_passed,
        "hard_gate_planned": hg_planned,
        "hard_gate_run": hg_run,
        "hard_gate_passed": hg_ok,
        "hard_gate_failed": hg_run - hg_ok,
        "self_test_planned": st_planned,
        "self_test_run": st_run,
        "self_test_passed": st_ok,
        "self_test_failed": st_run - st_ok,
        "total_duration_seconds": round(
            sum(float(r.get("duration_seconds", 0.0)) for r in results), 3
        ),
        "overall_status": "passed" if all_passed else "failed",
    }


def build_replacements(output_dir: Optional[Path], repo_root: Path) -> List[Tuple[str, str]]:
    pairs: List[Tuple[str, str]] = []
    candidates = []
    if output_dir is not None:
        candidates.append((str(output_dir), "<OUTPUT_DIR>"))
    candidates.append((str(repo_root), "<REPO_ROOT>"))
    try:
        home = Path.home()
    except RuntimeError:
        home = None
    if home is not None:
        candidates.append((str(home), "<HOME_DIR>"))
    for candidate, placeholder in candidates:
        if candidate and candidate not in ("/", "."):
            pairs.append((candidate, placeholder))
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def sanitize_text(text: str, replacements: Sequence[Tuple[str, str]]) -> str:
    for needle, placeholder in replacements:
        if needle:
            text = text.replace(needle, placeholder)
    text = TMP_PATH_RE.sub(lambda m: "<TMP_PATH>" + m.group(0)[4:], text)
    return text


def sanitize_json_value(
    value: Any, replacements: Sequence[Tuple[str, str]]
) -> Any:
    if isinstance(value, str):
        return sanitize_text(value, replacements)
    if isinstance(value, list):
        return [sanitize_json_value(item, replacements) for item in value]
    if isinstance(value, dict):
        out: Dict[Any, Any] = {}
        for key, val in value.items():
            new_key = (
                sanitize_text(key, replacements) if isinstance(key, str) else key
            )
            out[new_key] = sanitize_json_value(val, replacements)
        return out
    return value


def run_probe(
    argv: Sequence[str], cwd: Path, timeout: float = 60
) -> Dict[str, Any]:
    try:
        proc = subprocess.run(
            list(argv),
            cwd=str(cwd),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return {
            "argv": list(argv),
            "returncode": None,
            "timed_out": True,
            "error": "timeout",
            "stdout": b"",
            "stderr": b"",
        }
    except OSError as exc:
        return {
            "argv": list(argv),
            "returncode": None,
            "timed_out": False,
            "error": f"{type(exc).__name__}: {exc}",
            "stdout": b"",
            "stderr": b"",
        }
    return {
        "argv": list(argv),
        "returncode": proc.returncode,
        "timed_out": False,
        "error": None,
        "stdout": proc.stdout,
        "stderr": proc.stderr,
    }


def capture_environment(repo_root: Path) -> Dict[str, Any]:
    head = run_probe(["git", "rev-parse", "HEAD"], repo_root)
    status = run_probe(
        ["git", "status", "--porcelain=v1", "--untracked-files=all"], repo_root
    )
    diff = run_probe(["git", "diff", "--binary", "HEAD"], repo_root, timeout=120)
    go_env_cmd = [
        "go",
        "env",
        "-json",
        "GOOS",
        "GOARCH",
        "GOVERSION",
        "GOMAXPROCS",
        "GOFLAGS",
        "GOTOOLCHAIN",
        "CGO_ENABLED",
    ]
    go_env_probe = run_probe(go_env_cmd, repo_root)
    go_env: Dict[str, Any] = {}
    if go_env_probe["returncode"] == 0 and go_env_probe["stdout"]:
        try:
            decoded = json.loads(go_env_probe["stdout"].decode("utf-8", errors="replace"))
            if isinstance(decoded, dict):
                go_env = decoded
        except json.JSONDecodeError:
            go_env = {}

    def stdout_text(probe: Dict[str, Any]) -> str:
        return probe["stdout"].decode("utf-8", errors="replace").strip()

    status_text = status["stdout"].decode("utf-8", errors="replace")
    status_sha = (
        sha256_bytes(status["stdout"]) if status["returncode"] == 0 else None
    )
    diff_sha = sha256_bytes(diff["stdout"]) if diff["returncode"] == 0 else None
    effective_maxprocs = (
        go_env.get("GOMAXPROCS")
        or os.environ.get("GOMAXPROCS")
        or str(os.cpu_count() or "")
    )
    effective_go = {
        "GOOS": go_env.get("GOOS") or os.environ.get("GOOS", ""),
        "GOARCH": go_env.get("GOARCH") or os.environ.get("GOARCH", ""),
        "GOVERSION": go_env.get("GOVERSION", ""),
        "GOMAXPROCS": effective_maxprocs,
    }
    return {
        "repo_root": ".",
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "GOOS": effective_go["GOOS"],
        "GOARCH": effective_go["GOARCH"],
        "GOVERSION": effective_go["GOVERSION"],
        "GOMAXPROCS": effective_go["GOMAXPROCS"],
        "process_env": {
            key: os.environ[key] for key in RELEVANT_ENV if key in os.environ
        },
        "go_env": go_env,
        "go_env_command": go_env_cmd,
        "go_env_returncode": go_env_probe["returncode"],
        "go_env_error": go_env_probe["error"],
        "git": {
            "head": stdout_text(head) or None,
            "head_returncode": head["returncode"],
            "head_error": head["error"],
            "status_sha256": status_sha,
            "status_returncode": status["returncode"],
            "status_error": status["error"],
            "status_line_count": len(
                [line for line in status_text.splitlines() if line]
            ),
            "worktree_diff_binary_sha256": diff_sha,
            "worktree_diff_returncode": diff["returncode"],
            "worktree_diff_error": diff["error"],
        },
        "git_head": stdout_text(head) or None,
        "git_status_sha256": status_sha,
    }


def _kill_process_tree(proc: subprocess.Popen) -> None:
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


def run_command(
    step: Dict[str, Any],
    repo_root: Path,
    output_dir: Path,
    max_output_chars: int,
    full_logs: bool,
    replacements: Sequence[Tuple[str, str]],
) -> Dict[str, Any]:
    logs_dir = output_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    out_rel = f"logs/{step['id']}.stdout.log"
    err_rel = f"logs/{step['id']}.stderr.log"
    out_path = output_dir / out_rel
    err_path = output_dir / err_rel
    argv = list(step["argv"])
    timeout_seconds = int(step["timeout_seconds"])

    started_dt = utc_now()
    started_at = format_utc(started_dt)
    timed_out = False
    spawn_error: Optional[str] = None
    returncode: Optional[int] = 127

    with out_path.open("wb") as out_fh, err_path.open("wb") as err_fh:
        try:
            proc = subprocess.Popen(
                argv,
                cwd=str(repo_root),
                stdin=subprocess.DEVNULL,
                stdout=out_fh,
                stderr=err_fh,
                start_new_session=(os.name == "posix"),
            )
        except OSError as exc:
            spawn_error = f"{type(exc).__name__}: {exc}"
            err_fh.write((spawn_error + "\n").encode("utf-8"))
            returncode = 127
            proc = None
        if proc is not None:
            try:
                proc.wait(timeout=timeout_seconds)
                returncode = proc.returncode if proc.returncode is not None else 1
            except subprocess.TimeoutExpired:
                timed_out = True
                returncode = 124
                _kill_process_tree(proc)
                try:
                    proc.wait(timeout=10)
                except (subprocess.TimeoutExpired, OSError):
                    _kill_process_tree(proc)

    finished_dt = utc_now()
    finished_at = format_utc(finished_dt)
    duration = round((finished_dt - started_dt).total_seconds(), 3)

    try:
        raw_stdout = out_path.read_bytes()
    except OSError:
        raw_stdout = b""
    try:
        raw_stderr = err_path.read_bytes()
    except OSError:
        raw_stderr = b""

    full_stdout = sanitize_text(
        raw_stdout.decode("utf-8", errors="replace"), replacements
    )
    full_stderr = sanitize_text(
        raw_stderr.decode("utf-8", errors="replace"), replacements
    )
    stdout_excerpt, stdout_truncated = truncate_output(
        full_stdout, max_output_chars
    )
    stderr_excerpt, stderr_truncated = truncate_output(
        full_stderr, max_output_chars
    )

    log_stdout = full_stdout if full_logs else stdout_excerpt
    log_stderr = full_stderr if full_logs else stderr_excerpt
    try:
        out_path.write_text(log_stdout, encoding="utf-8")
        err_path.write_text(log_stderr, encoding="utf-8")
    except OSError as exc:
        spawn_error = spawn_error or f"log-write-error: {type(exc).__name__}: {exc}"

    status = classify_command(returncode, timed_out, spawn_error)
    return {
        "id": step["id"],
        "kind": step["kind"],
        "argv": argv,
        "command": shlex.join(argv),
        "timeout_seconds": timeout_seconds,
        "returncode": returncode,
        "timed_out": timed_out,
        "spawn_error": spawn_error,
        "status": status,
        "passed": status == "passed",
        "duration_seconds": duration,
        "started_at": started_at,
        "finished_at": finished_at,
        "stdout": stdout_excerpt,
        "stderr": stderr_excerpt,
        "stdout_truncated": stdout_truncated,
        "stderr_truncated": stderr_truncated,
        "stdout_chars": len(full_stdout),
        "stderr_chars": len(full_stderr),
        "stdout_log": out_rel,
        "stderr_log": err_rel,
        "logs_full": bool(full_logs),
    }


def generate_manifest_text(entries: Sequence[Tuple[str, bytes]]) -> str:
    """Build sha256sum-compatible manifest text from (relative_path, bytes)."""
    lines: List[str] = []
    seen = set()
    for rel, data in sorted(entries, key=lambda item: item[0]):
        if not rel or rel.startswith("/"):
            raise ValueError(f"unsafe manifest path: {rel!r}")
        parts = Path(rel).parts
        if ".." in parts:
            raise ValueError(f"unsafe manifest path: {rel!r}")
        if rel in seen:
            raise ValueError(f"duplicate manifest path: {rel!r}")
        seen.add(rel)
        lines.append(f"{sha256_bytes(data)}  {rel}\n")
    return "".join(lines)


def collect_manifest_entries(output_dir: Path) -> List[Tuple[str, bytes]]:
    entries: List[Tuple[str, bytes]] = []
    for path in sorted(output_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(output_dir).as_posix()
        if rel == "manifest.sha256":
            continue
        entries.append((rel, path.read_bytes()))
    return entries


def build_summary_payload(
    mode: str,
    started_at: str,
    finished_at: str,
    parameters: Dict[str, Any],
    environment: Dict[str, Any],
    plan: Sequence[Dict[str, Any]],
    results: Sequence[Dict[str, Any]],
) -> Dict[str, Any]:
    summary = summarize_results(plan, results)
    return {
        "tool": TOOL_NAME,
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "started_at": started_at,
        "finished_at": finished_at,
        "generated_at": finished_at,
        "status": summary["overall_status"],
        "overall_status": summary["overall_status"],
        "disclaimer": DISCLAIMER,
        "disclaimers": list(DISCLAIMERS),
        "claim_scope": CLAIM_SCOPE,
        "external_signoff_claimed": False,
        "p0_completion_claimed": False,
        "b16_b21_b22_closure_claimed": False,
        "sanitization": {
            "repo_root": "<REPO_ROOT>",
            "output_dir": "<OUTPUT_DIR>",
            "home_dir": "<HOME_DIR>",
            "tmp_paths": "<TMP_PATH>/...",
            "scope": "summary and log text values where possible",
        },
        "parameters": dict(parameters),
        "environment": environment,
        "commands": list(results),
        "summary": summary,
        "artifacts": {
            "summary": "summary.json",
            "logs_dir": "logs",
            "manifest": "manifest.sha256",
        },
    }


def validate_args(
    args: argparse.Namespace, repo_root: Path
) -> Tuple[Optional[Path], Optional[List[str]]]:
    if args.timeout > MAX_TIMEOUT_SECONDS:
        raise ValidationError(
            f"--timeout must be <= {MAX_TIMEOUT_SECONDS}, got {args.timeout}"
        )
    if args.max_output_chars > MAX_OUTPUT_CHARS_ALLOWED:
        raise ValidationError(
            f"--max-output-chars must be <= {MAX_OUTPUT_CHARS_ALLOWED}, "
            f"got {args.max_output_chars}"
        )
    if "\x00" in args.output_dir:
        raise ValidationError("--output-dir must not contain NUL bytes")
    if "\x00" in args.only:
        raise ValidationError("--only must not contain NUL bytes")
    if args.execute and not args.output_dir.strip():
        raise ValidationError(
            "--execute requires an explicit --output-dir (refusing to write "
            "to the repository or default location)"
        )
    selected = parse_selection(args.only)
    output_dir: Optional[Path] = None
    if args.output_dir.strip():
        raw_path = Path(args.output_dir).expanduser()
        if not raw_path.is_absolute():
            raw_path = repo_root / raw_path
        if raw_path.is_symlink():
            raise ValidationError(f"--output-dir is a symlink: {raw_path}")
        out = raw_path.resolve()
        check_safe_output_dir(out, repo_root)
        if out.exists():
            if out.is_symlink():
                raise ValidationError(f"--output-dir is a symlink: {out}")
            if not out.is_dir():
                raise ValidationError(
                    f"--output-dir exists and is not a directory: {out}"
                )
            if any(out.iterdir()):
                raise ValidationError(
                    f"--output-dir must be empty or non-existent "
                    f"(refusing to overwrite): {out}"
                )
        output_dir = out
    return output_dir, selected


def print_plan(
    repo_root: Path,
    output_label: str,
    plan: Sequence[Dict[str, Any]],
    timeout_seconds: int,
    max_output_chars: int,
    full_logs: bool,
) -> None:
    counts = plan_counts(plan)
    print("P0-HARD-GATE-ARCHIVE DRY-RUN: no processes started and no files written")
    print(f"NOTE: {DISCLAIMER}")
    print(f"repo_root: {repo_root}")
    print(f"output_dir: {output_label}")
    print(f"commands_total: {counts['commands_total']}")
    print(f"hard_gate_commands: {counts['hard_gate_commands']}")
    print(f"self_test_commands: {counts['self_test_commands']}")
    print(f"timeout_seconds_per_command: {timeout_seconds}")
    print(f"max_output_chars: {max_output_chars}")
    print(f"full_logs: {bool(full_logs)}")
    print(f"command plan ({len(plan)} commands):")
    for step in plan:
        print("")
        print(f"[{step['kind']}] {step['id']}")
        print(f"  argv: {json.dumps(step['argv'], ensure_ascii=False)}")
        print(f"  cmd: {step['command']}")
        print(f"  timeout_seconds: {step['timeout_seconds']}")
    print("")
    print(
        "NOTE: --execute with an explicit empty --output-dir is required to "
        "run commands and write summary.json/logs/manifest.sha256."
    )
    print(
        "NOTE: recorded status reflects only actual local command results; "
        "this archive is not external sign-off and does not claim P0 closure."
    )


def self_test() -> None:
    """Pure in-memory checks: no subprocesses and no filesystem writes."""
    assert positive_int("1") == 1
    assert positive_int("3600") == 3600
    for bad in ("0", "-1", "+2", "1.5", "abc", "", " 0"):
        try:
            positive_int(bad)
        except argparse.ArgumentTypeError:
            pass
        else:
            raise AssertionError(f"positive_int accepted invalid value {bad!r}")

    # Pass/fail/timeout/spawn-error classification.
    assert classify_command(0, False) == "passed"
    assert classify_command(1, False) == "failed"
    assert classify_command(2, False) == "failed"
    assert classify_command(124, True) == "timeout"
    assert classify_command(0, True) == "timeout"
    assert classify_command(127, False, "OSError: missing") == "spawn-error"
    assert classify_command(None, False) == "spawn-error"

    # Bounded output helper.
    short, short_truncated = truncate_output("hello", 20)
    assert short == "hello" and not short_truncated
    long_text, long_truncated = truncate_output("a" * 1000, 64)
    assert long_truncated and len(long_text) <= 64 and "truncated" in long_text
    empty, empty_truncated = truncate_output("abc", 0)
    assert empty == "" and empty_truncated

    # Plan counts and pinned command coverage.
    plan = build_plan()
    counts = plan_counts(plan)
    assert counts["commands_total"] == len(COMMAND_DEFS)
    assert counts["hard_gate_commands"] == 8, counts
    assert counts["self_test_commands"] >= 7, counts
    assert counts["commands_total"] == (
        counts["hard_gate_commands"] + counts["self_test_commands"]
    )
    argvs = [step["argv"] for step in plan]
    expected_hard_gates = [
        ["go", "build", "./..."],
        ["go", "vet", "./..."],
        ["go", "test", "-count=1", "./..."],
        ["go", "test", "-race", "-shuffle=on", "./..."],
        ["go", "test", "-tags", "ws_faultinject", "-race", "./..."],
        ["go", "run", "scripts/releasecheck/main.go"],
        [
            "go",
            "run",
            "scripts/lockgraph/main.go",
            "-check",
            "-baseline",
            "docs/design/lock_graph.json",
        ],
        ["python3", ".github/scripts/run_perf_gate.py", "--self-test"],
    ]
    for expected in expected_hard_gates:
        assert expected in argvs, f"missing pinned command: {expected}"
    for script in (
        ".github/scripts/p0_matrix_check.py",
        ".github/scripts/p0_threshold_packet_check.py",
        ".github/scripts/p0_baseline_manifest.py",
        ".github/scripts/p0_baseline_archive.py",
        ".github/scripts/p0_network_fault_harness.py",
        ".github/scripts/p0_scheduler_stress.py",
        ".github/scripts/p0_p4_readiness.py",
    ):
        assert ["python3", script, "--self-test"] in argvs, script
    for step in plan:
        assert isinstance(step["argv"], list) and step["argv"]
        assert step["command"] == shlex.join(step["argv"])
        assert step["timeout_seconds"] == DEFAULT_TIMEOUT_SECONDS
    assert all(step["kind"] in ("hard_gate", "self_test") for step in plan)

    # Selection parsing and counts.
    assert parse_selection("") is None
    selected = parse_selection("go-build,run-perf-gate-self-test")
    assert selected == ["go-build", "run-perf-gate-self-test"]
    subset = build_plan(selected=selected)
    assert plan_counts(subset) == {
        "commands_total": 2,
        "hard_gate_commands": 2,
        "self_test_commands": 0,
    }
    for bad in ("unknown", "go-build,go-build", "go-build,", ","):
        try:
            parse_selection(bad)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"parse_selection accepted invalid value {bad!r}")

    # Output directory safety (pure path checks; no filesystem access).
    repo = Path("/data/code/git/ws")
    for bad_path in (
        Path("/"),
        repo,
        repo.parent,
        Path("/etc"),
        Path("/home"),
        Path("/tmp"),
        repo / ".git" / "out",
    ):
        try:
            check_safe_output_dir(bad_path, repo)
        except ValidationError:
            pass
        else:
            raise AssertionError(f"check_safe_output_dir accepted {bad_path}")
    check_safe_output_dir(Path("/tmp/p0-hard-gate-archive-selftest"), repo)

    # Path sanitization.
    replacements = build_replacements(
        Path("/tmp/p0-hard-gate-out"), Path("/data/code/git/ws")
    )
    sanitized = sanitize_text(
        "repo=/data/code/git/ws/foo out=/tmp/p0-hard-gate-out/log "
        "tmp=/tmp/go-build123/b0",
        replacements,
    )
    assert "/data/code/git/ws" not in sanitized, sanitized
    assert "/tmp/p0-hard-gate-out" not in sanitized, sanitized
    assert "<REPO_ROOT>/foo" in sanitized, sanitized
    assert "<OUTPUT_DIR>/log" in sanitized, sanitized
    assert "<TMP_PATH>/go-build123/b0" in sanitized, sanitized

    # Result summary aggregation.
    fake_plan = [
        {"id": "a", "kind": "hard_gate"},
        {"id": "b", "kind": "hard_gate"},
        {"id": "c", "kind": "self_test"},
    ]
    fake_results = [
        {
            "id": "a",
            "kind": "hard_gate",
            "returncode": 0,
            "timed_out": False,
            "status": "passed",
            "duration_seconds": 1.25,
        },
        {
            "id": "b",
            "kind": "hard_gate",
            "returncode": 124,
            "timed_out": True,
            "status": "timeout",
            "duration_seconds": 2.5,
        },
        {
            "id": "c",
            "kind": "self_test",
            "returncode": 1,
            "timed_out": False,
            "status": "failed",
            "duration_seconds": 0.75,
        },
    ]
    summary = summarize_results(fake_plan, fake_results)
    assert summary["total_commands_planned"] == 3
    assert summary["total_commands_run"] == 3
    assert summary["passed_commands"] == 1
    assert summary["failed_commands"] == 2
    assert summary["timed_out_commands"] == 1
    assert summary["all_commands_passed"] is False
    assert summary["all_commands_exit_zero"] is False
    assert summary["hard_gate_passed"] == 1
    assert summary["hard_gate_failed"] == 1
    assert summary["self_test_passed"] == 0
    assert summary["self_test_failed"] == 1
    assert summary["total_duration_seconds"] == 4.5
    assert summary["overall_status"] == "failed"

    fake_ok = [
        dict(r, returncode=0, timed_out=False, status="passed")
        for r in fake_results
    ]
    summary_ok = summarize_results(fake_plan, fake_ok)
    assert summary_ok["all_commands_passed"] is True
    assert summary_ok["overall_status"] == "passed"

    # Summary payload disclaimers and no external sign-off/completion claim.
    started = "2027-01-01T00:00:00Z"
    payload = build_summary_payload(
        "execute",
        started,
        started,
        {"timeout_seconds": 10, "max_output_chars": 100},
        {"repo_root": "."},
        fake_plan,
        fake_results,
    )
    assert payload["external_signoff_claimed"] is False
    assert payload["p0_completion_claimed"] is False
    assert payload["b16_b21_b22_closure_claimed"] is False
    assert payload["disclaimer"] == DISCLAIMER
    assert "NOT external" in payload["disclaimer"]
    assert payload["summary"]["overall_status"] == "failed"
    assert payload["status"] == "failed"
    json.dumps(payload, sort_keys=True)

    # Manifest generation: sorted relative paths with exact sha256 lines.
    entries = [
        ("summary.json", b'{"a":1}\n'),
        ("logs/go-build.stdout.log", b"ok\n"),
    ]
    manifest = generate_manifest_text(entries)
    lines = manifest.splitlines()
    assert len(lines) == 2
    assert lines[0] == f"{sha256_bytes(b'ok\n')}  logs/go-build.stdout.log"
    assert lines[1] == f"{sha256_bytes(b'{\"a\":1}\n')}  summary.json"
    for line in lines:
        digest, rel = line.split("  ", 1)
        assert len(digest) == 64
        assert not rel.startswith("/") and ".." not in Path(rel).parts
    for unsafe in ("/abs/path", "../escape"):
        try:
            generate_manifest_text([(unsafe, b"x")])
        except ValueError:
            pass
        else:
            raise AssertionError(f"manifest accepted unsafe path {unsafe!r}")

    print(
        "P0-HARD-GATE-ARCHIVE SELF-TEST OK "
        "(no subprocesses, no filesystem writes)"
    )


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
        "--output-dir",
        default="",
        help=(
            "explicit empty output directory (required with --execute; relative "
            "paths resolve against repo root)"
        ),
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
        "--max-output-chars",
        type=positive_int,
        default=DEFAULT_MAX_OUTPUT_CHARS,
        help=(
            "max stdout/stderr characters kept in summary/log excerpt per stream "
            f"(default {DEFAULT_MAX_OUTPUT_CHARS}, max {MAX_OUTPUT_CHARS_ALLOWED})"
        ),
    )
    parser.add_argument(
        "--full-logs",
        "--save-full-logs",
        dest="full_logs",
        action="store_true",
        help="write complete sanitized stdout/stderr logs instead of bounded excerpts",
    )
    parser.add_argument(
        "--only",
        default="",
        help="optional comma-separated command ids to run/plan (default: all)",
    )
    parser.add_argument(
        "--repo-root",
        default="",
        help="repository root (default: repo containing this script)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run pure built-in checks and exit (no processes or filesystem writes)",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0

    repo_root = (
        Path(args.repo_root).expanduser().resolve()
        if args.repo_root
        else Path(__file__).resolve().parents[2]
    )
    if not repo_root.is_dir():
        print(
            f"P0-HARD-GATE-ARCHIVE ERROR: repo root not found: {repo_root}",
            file=sys.stderr,
        )
        return 2

    try:
        output_dir, selected = validate_args(args, repo_root)
    except ValidationError as exc:
        print(f"P0-HARD-GATE-ARCHIVE ERROR: {exc}", file=sys.stderr)
        return 2

    plan = build_plan(timeout_seconds=args.timeout, selected=selected)
    output_label = (
        str(output_dir) if output_dir is not None else OUTPUT_DIR_PLACEHOLDER
    )

    if not args.execute:
        print_plan(
            repo_root,
            output_label,
            plan,
            args.timeout,
            args.max_output_chars,
            args.full_logs,
        )
        return 0

    if output_dir is None:
        print(
            "P0-HARD-GATE-ARCHIVE ERROR: --execute requires --output-dir",
            file=sys.stderr,
        )
        return 2

    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "logs").mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(
            f"P0-HARD-GATE-ARCHIVE ERROR: failed to create output dir "
            f"{output_dir}: {exc}",
            file=sys.stderr,
        )
        return 2

    replacements = build_replacements(output_dir, repo_root)
    started_at = format_utc(utc_now())
    print(f"NOTE: {DISCLAIMER}")
    print(
        f"INFO: repo_root={repo_root} output_dir={output_dir} "
        f"commands={len(plan)} timeout={args.timeout}s "
        f"max_output_chars={args.max_output_chars} full_logs={bool(args.full_logs)}"
    )

    environment = capture_environment(repo_root)
    results: List[Dict[str, Any]] = []
    for step in plan:
        print(f"RUN [{step['id']}]: {step['command']}", flush=True)
        result = run_command(
            step=step,
            repo_root=repo_root,
            output_dir=output_dir,
            max_output_chars=args.max_output_chars,
            full_logs=args.full_logs,
            replacements=replacements,
        )
        results.append(result)
        print(
            f"  -> rc={result['returncode']} status={result['status']} "
            f"duration={result['duration_seconds']:.3f}s "
            f"log={result['stdout_log']}",
            flush=True,
        )

    finished_at = format_utc(utc_now())
    parameters = {
        "timeout_seconds": args.timeout,
        "max_output_chars": args.max_output_chars,
        "full_logs": bool(args.full_logs),
        "output_dir": "<OUTPUT_DIR>",
        "selected_commands": list(selected) if selected is not None else [],
        "repo_root": ".",
    }
    payload = build_summary_payload(
        mode="execute",
        started_at=started_at,
        finished_at=finished_at,
        parameters=parameters,
        environment=environment,
        plan=plan,
        results=results,
    )
    payload = sanitize_json_value(payload, replacements)
    summary_path = output_dir / "summary.json"
    try:
        summary_path.write_text(
            json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )
        manifest_text = generate_manifest_text(
            collect_manifest_entries(output_dir)
        )
        (output_dir / "manifest.sha256").write_text(
            manifest_text, encoding="utf-8"
        )
    except (OSError, ValueError) as exc:
        print(
            f"P0-HARD-GATE-ARCHIVE ERROR: failed to write archive: {exc}",
            file=sys.stderr,
        )
        return 2

    summary = payload["summary"]
    print(f"SUMMARY: {summary_path}")
    print(f"MANIFEST: {output_dir / 'manifest.sha256'}")
    print(
        "TOTAL={total_commands_run}/{total_commands_planned} "
        "PASSED={passed_commands} FAILED={failed_commands} "
        "TIMED_OUT={timed_out_commands} "
        "HARD_GATE_OK={hard_gate_passed}/{hard_gate_run} "
        "SELF_TEST_OK={self_test_passed}/{self_test_run}".format(**summary)
    )
    print(f"NOTE: {DISCLAIMER}")
    return 0 if summary["all_commands_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
