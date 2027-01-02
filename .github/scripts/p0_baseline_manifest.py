#!/usr/bin/env python3
"""P0 baseline/environment manifest collector.

Emits a JSON manifest pinning the repository/worktree fingerprint, toolchain,
host shape and baseline input artifacts used by P0 gate runs. This is a
repository-side reproducibility aid only: it does not run load tests, does not
produce performance measurements and is not external review/sign-off evidence.

Usage:
  python3 .github/scripts/p0_baseline_manifest.py            # print JSON
  python3 .github/scripts/p0_baseline_manifest.py --output PATH
  python3 .github/scripts/p0_baseline_manifest.py --self-test
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

MANIFEST_VERSION = 1

BASELINE_INPUTS = (
    "go.mod",
    "go.sum",
    "testdata/bench/1.27.5-linux-amd64-wsx.txt",
    "docs/design/lock_graph.json",
    "example/config.json",
    ".github/scripts/run_perf_gate.py",
    ".github/scripts/run_slow_consumer_matrix.py",
    ".github/scripts/check_loadtest.py",
    ".github/scripts/p0_matrix_check.py",
    ".github/scripts/p0_network_fault_harness.py",
    ".github/scripts/p0_scheduler_stress.py",
    ".github/scripts/p0_threshold_packet_check.py",
    ".github/scripts/p0_baseline_archive.py",
    ".github/scripts/p0_baseline_runs.py",
    ".github/scripts/p0_hard_gate_archive.py",
    ".github/scripts/p0_p4_candidate_manifest.py",
    ".github/scripts/p0_p4_readiness.py",
    ".github/workflows/performance-periodic.yml",
    "docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md",
    "docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md",
    "docs/performance/design_reviews/p0_threshold_final_approval_2027-01-01.md",
)

PINNED_COMMANDS = (
    "go build ./...",
    "go vet ./...",
    "go test -count=1 ./...",
    "go test -race -shuffle=on ./...",
    "go test -tags ws_faultinject -race ./...",
    "go run scripts/releasecheck/main.go",
    "go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json",
    "python3 .github/scripts/run_perf_gate.py --self-test",
    "python3 .github/scripts/p0_baseline_manifest.py --self-test",
    "python3 .github/scripts/p0_matrix_check.py --self-test",
    "python3 .github/scripts/p0_matrix_check.py",
    "python3 .github/scripts/p0_network_fault_harness.py --self-test",
    "python3 .github/scripts/p0_scheduler_stress.py --self-test",
    "python3 .github/scripts/p0_scheduler_stress.py --dry-run --count 1",
    "python3 .github/scripts/p0_threshold_packet_check.py --self-test",
    "python3 .github/scripts/p0_threshold_packet_check.py",
    "python3 .github/scripts/p0_baseline_archive.py --self-test",
    "python3 .github/scripts/p0_baseline_runs.py --self-test",
    "python3 .github/scripts/p0_baseline_runs.py --dry-run --rounds 1 --targets 10000",
    "python3 .github/scripts/p0_hard_gate_archive.py --self-test",
    "python3 .github/scripts/p0_hard_gate_archive.py --dry-run",
    "python3 .github/scripts/p0_p4_candidate_manifest.py --self-test",
    "python3 .github/scripts/p0_p4_readiness.py --self-test",
)

RELEVANT_ENV = (
    "GOMAXPROCS",
    "GOGC",
    "GOMEMLIMIT",
    "GOFLAGS",
    "GOTOOLCHAIN",
    "GOOS",
    "GOARCH",
    "CGO_ENABLED",
)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_cpu_model(cpuinfo: str) -> Optional[str]:
    for line in cpuinfo.splitlines():
        if line.lower().startswith("model name") and ":" in line:
            model = line.split(":", 1)[1].strip()
            if model:
                return model
    return None


def run_capture(cmd: List[str], cwd: Path, binary: bool = False) -> Dict[str, Any]:
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"command": cmd, "returncode": None, "error": str(exc)}
    if binary:
        return {"command": cmd, "returncode": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr}
    return {
        "command": cmd,
        "returncode": proc.returncode,
        "stdout": proc.stdout.decode("utf-8", "replace").strip(),
        "stderr": proc.stderr.decode("utf-8", "replace").strip(),
    }


def baseline_input_fingerprints(root: Path) -> Dict[str, Dict[str, Any]]:
    result: Dict[str, Dict[str, Any]] = {}
    for rel in BASELINE_INPUTS:
        path = root / rel
        if not path.is_file():
            result[rel] = {"exists": False}
            continue
        result[rel] = {
            "exists": True,
            "size": path.stat().st_size,
            "sha256": sha256_file(path),
        }
    return result


def git_manifest(root: Path) -> Dict[str, Any]:
    head = run_capture(["git", "rev-parse", "HEAD"], root)
    status = run_capture(["git", "status", "--porcelain=v1", "--untracked-files=all"], root)
    diff = run_capture(["git", "diff", "--binary", "HEAD"], root, binary=True)
    diff_stdout = diff.get("stdout")
    diff_sha = sha256_bytes(diff_stdout) if isinstance(diff_stdout, bytes) else None
    status_stdout = status.get("stdout", "")
    return {
        "head": head.get("stdout") or None,
        "head_returncode": head.get("returncode"),
        "worktree_diff_binary_sha256": diff_sha,
        "worktree_diff_returncode": diff.get("returncode"),
        "status_sha256": sha256_bytes(status_stdout.encode("utf-8")),
        "status_line_count": len([line for line in status_stdout.splitlines() if line]),
    }


def go_manifest(root: Path) -> Dict[str, Any]:
    version = run_capture(["go", "version"], root)
    env_json = run_capture(["go", "env", "-json", "GOOS", "GOARCH", "GOVERSION", "GOMAXPROCS", "GOFLAGS"], root)
    env_decoded: Dict[str, Any] = {}
    if env_json.get("returncode") == 0 and env_json.get("stdout"):
        try:
            env_decoded = json.loads(env_json["stdout"])
        except json.JSONDecodeError:
            env_decoded = {}
    return {
        "version": version.get("stdout") or None,
        "version_returncode": version.get("returncode"),
        "env": env_decoded,
        "process_env": {key: os.environ[key] for key in RELEVANT_ENV if key in os.environ},
    }


def host_manifest() -> Dict[str, Any]:
    cpu_model = None
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        try:
            cpu_model = parse_cpu_model(cpuinfo.read_text(encoding="utf-8", errors="replace"))
        except OSError:
            cpu_model = None
    return {
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cpu_model,
        "python_version": platform.python_version(),
    }


def build_manifest(root: Path) -> Dict[str, Any]:
    return {
        "manifest_version": MANIFEST_VERSION,
        "note": "repository-side P0 reproducibility manifest; not a performance measurement or external sign-off",
        "repo_root": ".",
        "git": git_manifest(root),
        "go": go_manifest(root),
        "host": host_manifest(),
        "baseline_inputs": baseline_input_fingerprints(root),
        "pinned_commands": list(PINNED_COMMANDS),
        "baseline_environment_policy": {
            "local_reference": "GOMAXPROCS=4, same host/kernel/Go/GC settings per comparison; do not mix hosts",
            "ci_reference": "ubuntu-latest + go.mod Go version + fixed workflow inputs; separate from local evidence",
            "ratio_and_window": "record raw samples and environment; see proposal §4.1 and PRF-6c template",
        },
    }


def self_test() -> None:
    assert sha256_bytes(b"") == (
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    )
    assert sha256_bytes(b"abc") == (
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )
    assert parse_cpu_model("processor\t: 0\nmodel name\t: Example CPU\n") == "Example CPU"
    assert parse_cpu_model("processor\t: 0\n") is None
    assert parse_cpu_model("") is None
    sample = {"b": 1, "a": [2, 3]}
    encoded = json.dumps(sample, sort_keys=True, separators=(",", ":"))
    assert encoded == '{"a":[2,3],"b":1}'
    root = Path(__file__).resolve().parents[2]
    assert root.is_dir()
    assert (root / "go.mod").is_file()
    assert len(PINNED_COMMANDS) >= 9
    assert "testdata/bench/1.27.5-linux-amd64-wsx.txt" in BASELINE_INPUTS
    assert ".github/scripts/p0_matrix_check.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_network_fault_harness.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_scheduler_stress.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_threshold_packet_check.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_baseline_archive.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_baseline_runs.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_p4_readiness.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_hard_gate_archive.py" in BASELINE_INPUTS
    assert ".github/scripts/p0_p4_candidate_manifest.py" in BASELINE_INPUTS
    assert "python3 .github/scripts/p0_hard_gate_archive.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_p4_readiness.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_baseline_archive.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_threshold_packet_check.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_scheduler_stress.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_network_fault_harness.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_matrix_check.py --self-test" in PINNED_COMMANDS
    assert "python3 .github/scripts/p0_matrix_check.py" in PINNED_COMMANDS
    print("P0-BASELINE-MANIFEST SELF-TEST OK")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Collect P0 baseline/environment manifest JSON")
    parser.add_argument("--repo-root", default="", help="repository root (default: script parent repo)")
    parser.add_argument("--output", default="", help="write JSON to this path instead of stdout")
    parser.add_argument("--self-test", action="store_true", help="run built-in checks and exit")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parents[2]
    manifest = build_manifest(root)
    text = json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    if args.output:
        out = Path(args.output)
        if not out.is_absolute():
            out = root / out
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
        print(f"wrote {out}")
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
