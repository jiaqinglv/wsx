#!/usr/bin/env python3
"""Archive and sanitize local P0 gate / slow-matrix summary artifacts.

Copies only the allow-listed summary/report files from a local /tmp run
directory into a repository archive directory, sanitizes absolute paths and
host names in text/JSON files, validates JSON, scans for obvious secrets, and
writes checksums plus a small archive.json manifest.

This is a repository-side bookkeeping helper only. Archived content is a
sanitized copy of local loopback summaries; it is NOT external review or
sign-off evidence.

Usage:
  python3 .github/scripts/p0_baseline_archive.py --source-dir DIR [--dest-dir DIR]
  python3 .github/scripts/p0_baseline_archive.py --source-dir DIR --dry-run
  python3 .github/scripts/p0_baseline_archive.py --self-test
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import os
import re
import socket
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ARCHIVE_VERSION = 1
DISCLAIMER = "local loopback summary only, not external sign-off"
DISCLAIMERS = [
    DISCLAIMER,
    "sanitized copy of local run artifacts; measurements are not altered",
    "not external review, certification, or sign-off evidence",
]

GATE_FILES = ("summary.json", "report.md", "metrics.csv", "hardware.json", "hardware.txt")
SLOW_FILES = ("summary.json", "report.md")
RUNS_FILES = ("summary.json", "report.md")

TEXT_SUFFIXES = {".json", ".md", ".csv", ".txt", ".log", ".rc"}
TMP_PATH_RE = re.compile(r"/tmp/[A-Za-z0-9._@%+/\-]+")
ABS_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9._:/<>-])/(?:[A-Za-z0-9._@%+\-]+(?:/[A-Za-z0-9._@%+\-]+)*)"
)

SECRET_PATTERNS = (
    ("private-key", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")),
    ("aws-access-key-id", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("github-token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b")),
    ("slack-token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
    ("openai-key", re.compile(r"\bsk-[A-Za-z0-9]{20,}\b")),
)


class ArchiveError(Exception):
    pass


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def safe_label(name: str) -> str:
    label = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip(".-")
    return label or "source"


def current_hostname() -> Optional[str]:
    try:
        name = socket.gethostname()
    except OSError:
        return None
    if len(name) >= 4 and name.lower() not in ("localhost",):
        return name
    return None


def build_replacements(source_dir: Path, root: Path) -> List[Tuple[str, str]]:
    pairs: List[Tuple[str, str]] = []
    for candidate, placeholder in (
        (str(source_dir), "<SOURCE_DIR>"),
        (str(root), "<REPO_ROOT>"),
        (str(Path.home()), "<HOME_DIR>"),
    ):
        if candidate and candidate not in ("/", "."):
            pairs.append((candidate, placeholder))
    # Longest needles first so nested paths are replaced by the most specific label.
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def sanitize_text(text: str, replacements: List[Tuple[str, str]], hostname: Optional[str]) -> str:
    for needle, placeholder in replacements:
        if needle:
            text = text.replace(needle, placeholder)
    text = TMP_PATH_RE.sub(lambda m: "<TMP_PATH>" + m.group(0)[4:], text)
    text = ABS_PATH_RE.sub("<ABS_PATH>", text)
    if hostname:
        host_re = re.compile(
            r"(?<![A-Za-z0-9._-])" + re.escape(hostname) + r"(?![A-Za-z0-9._-])"
        )
        text = host_re.sub("<HOST>", text)
    return text


def sanitize_json_value(value: Any, replacements: List[Tuple[str, str]], hostname: Optional[str]) -> Any:
    if isinstance(value, str):
        return sanitize_text(value, replacements, hostname)
    if isinstance(value, list):
        return [sanitize_json_value(v, replacements, hostname) for v in value]
    if isinstance(value, dict):
        out: Dict[Any, Any] = {}
        for key, val in value.items():
            new_key = sanitize_text(key, replacements, hostname) if isinstance(key, str) else key
            out[new_key] = sanitize_json_value(val, replacements, hostname)
        return out
    return value


def scan_secrets(text: str, label: str) -> None:
    for name, pattern in SECRET_PATTERNS:
        if pattern.search(text):
            raise ArchiveError(f"possible secret detected in {label} ({name})")


def parse_json_bytes(data: bytes, label: str) -> Any:
    try:
        return json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArchiveError(f"{label}: invalid JSON: {exc}") from exc


def sanitize_json(data: bytes, label: str, replacements: List[Tuple[str, str]], hostname: Optional[str]) -> bytes:
    obj = parse_json_bytes(data, label)
    sanitized = sanitize_json_value(obj, replacements, hostname)
    text = json.dumps(sanitized, indent=2, ensure_ascii=False) + "\n"
    # Guarantee output is valid JSON.
    try:
        json.loads(text)
    except json.JSONDecodeError as exc:
        raise ArchiveError(f"{label}: sanitized JSON failed validation: {exc}") from exc
    scan_secrets(text, label)
    return text.encode("utf-8")


def sanitize_text_file(data: bytes, label: str, replacements: List[Tuple[str, str]], hostname: Optional[str]) -> bytes:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ArchiveError(f"{label}: not valid UTF-8 text: {exc}") from exc
    text = sanitize_text(text, replacements, hostname)
    scan_secrets(text, label)
    return text.encode("utf-8")


def is_runs_summary(summary_obj: Any) -> bool:
    if not isinstance(summary_obj, dict):
        return False
    if summary_obj.get("tool") == "p0_baseline_runs.py":
        return True
    params = summary_obj.get("parameters")
    if isinstance(params, dict) and "rounds" in params:
        return True
    if "p0_completion_claimed" in summary_obj:
        return True
    if "mode" in summary_obj and any(
        key in summary_obj for key in ("results", "commands", "rounds", "plan")
    ):
        return True
    if isinstance(summary_obj.get("results"), list) and isinstance(
        summary_obj.get("commands"), list
    ):
        return True
    return False


def detect_kind(source: Path, forced: str, summary_obj: Optional[Any]) -> str:
    if forced in ("gate", "slow-matrix", "runs"):
        return forced
    if is_runs_summary(summary_obj):
        return "runs"
    if isinstance(summary_obj, dict):
        if "cases" in summary_obj and "scenarios" not in summary_obj:
            return "slow-matrix"
        if "required_targets" in summary_obj or "scenarios" in summary_obj:
            return "gate"
    if any((source / name).is_file() for name in ("metrics.csv", "hardware.json", "hardware.txt")):
        return "gate"
    raise ArchiveError(
        "cannot detect source kind; pass --kind auto, --kind gate, --kind slow-matrix, or --kind runs"
    )


def validate_runs_summary(summary_obj: Any, label: str = "summary.json") -> None:
    if not isinstance(summary_obj, dict):
        raise ArchiveError(f"{label}: multi-round summary must be a JSON object")
    if summary_obj.get("p0_completion_claimed") is True:
        raise ArchiveError(
            "refusing to archive multi-round summary: p0_completion_claimed is true"
        )
    status = summary_obj.get("status")
    if isinstance(status, str) and status.strip().lower() in (
        "fail", "failed", "error", "timeout", "timed_out",
    ):
        raise ArchiveError(f"refusing to archive failed multi-round summary: status={status!r}")
    summary = summary_obj.get("summary")
    if isinstance(summary, dict):
        if summary.get("all_commands_exit_zero") is False:
            raise ArchiveError(
                "refusing to archive failed multi-round summary: all_commands_exit_zero is false"
            )
        for key in ("failed_commands", "timed_out_commands"):
            value = summary.get(key)
            if isinstance(value, int) and value > 0:
                raise ArchiveError(
                    f"refusing to archive failed multi-round summary: {key}={value}"
                )
        planned = summary.get("rounds_planned")
        ok = summary.get("rounds_gate_exit_zero")
        if isinstance(planned, int) and isinstance(ok, int) and ok < planned:
            raise ArchiveError(
                "refusing to archive failed multi-round summary: "
                f"rounds_gate_exit_zero={ok} < rounds_planned={planned}"
            )
    for field in ("results", "commands", "rounds"):
        entries = summary_obj.get(field)
        if not isinstance(entries, list):
            continue
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                continue
            returncode = entry.get("returncode", entry.get("exit_code", entry.get("return_code")))
            if isinstance(returncode, int) and returncode != 0:
                raise ArchiveError(
                    f"refusing to archive failed multi-round summary: "
                    f"{field}[{index}].returncode={returncode}"
                )
            if entry.get("timed_out") is True:
                raise ArchiveError(
                    f"refusing to archive failed multi-round summary: {field}[{index}] timed out"
                )
            if entry.get("ok") is False:
                raise ArchiveError(
                    f"refusing to archive failed multi-round summary: {field}[{index}].ok is false"
                )
            entry_status = entry.get("status")
            if isinstance(entry_status, str) and entry_status.strip().lower() in (
                "fail", "failed", "error", "timeout", "timed_out", "nonzero",
            ):
                raise ArchiveError(
                    f"refusing to archive failed multi-round summary: "
                    f"{field}[{index}].status={entry_status!r}"
                )


def resolve_dest(raw_dest: str, source: Path, root: Path) -> Path:
    if raw_dest:
        dest_path = Path(raw_dest).expanduser()
        if not dest_path.is_absolute():
            dest_path = root / dest_path
    else:
        dest_path = root / "testdata" / "bench" / ("p0-archive-" + safe_label(source.name))
    if dest_path.is_symlink():
        raise ArchiveError(f"destination is a symlink: {dest_path}")
    dest = dest_path.resolve()
    if dest == Path("/"):
        raise ArchiveError("refusing to archive to filesystem root")
    if dest == root:
        raise ArchiveError("refusing to archive directly into repository root")
    if dest == source or source in dest.parents:
        raise ArchiveError("destination must not be inside source directory")
    if dest == Path.home():
        raise ArchiveError("refusing to archive directly into home directory")
    if dest.exists():
        if dest.is_symlink():
            raise ArchiveError(f"destination is a symlink: {dest}")
        if not dest.is_dir():
            raise ArchiveError(f"destination exists and is not a directory: {dest}")
    return dest


def resolve_manifest_path(raw_manifest: str, dest: Path, root: Path) -> Path:
    if raw_manifest:
        manifest_path = Path(raw_manifest).expanduser()
        if not manifest_path.is_absolute():
            manifest_path = root / manifest_path
    else:
        manifest_path = dest / "manifest.sha256"
    if manifest_path.is_symlink():
        raise ArchiveError(f"manifest path is a symlink: {manifest_path}")
    if manifest_path.exists() and manifest_path.is_dir():
        raise ArchiveError(f"manifest path is a directory: {manifest_path}")
    resolved = manifest_path.resolve()
    if resolved == Path("/"):
        raise ArchiveError("invalid manifest path")
    return resolved


def collect_standard_files(source: Path, allowed: Tuple[str, ...]) -> List[Tuple[str, Path, str]]:
    plan: List[Tuple[str, Path, str]] = []
    for name in allowed:
        path = source / name
        if path.is_symlink():
            raise ArchiveError(f"refusing symlink in source: {name}")
        if not path.exists():
            continue
        if not path.is_file():
            raise ArchiveError(f"expected regular file in source: {name}")
        kind = "json" if name.endswith(".json") else "text"
        plan.append((name, path, kind))
    if not plan:
        raise ArchiveError("no allowed summary files found in source directory")
    if not (source / "summary.json").is_file():
        raise ArchiveError("source directory must contain summary.json")
    return plan


def collect_raw_files(source: Path, already: set) -> List[Tuple[str, Path, str]]:
    plan: List[Tuple[str, Path, str]] = []
    for root_str, dirs, files in os.walk(source, followlinks=False):
        root_path = Path(root_str)
        for d in dirs:
            dp = root_path / d
            if dp.is_symlink():
                raise ArchiveError(f"refusing symlink directory in source: {dp.relative_to(source)}")
        for f in files:
            fp = root_path / f
            rel = fp.relative_to(source).as_posix()
            if fp.is_symlink():
                raise ArchiveError(f"refusing symlink file in source: {rel}")
            if not fp.is_file():
                raise ArchiveError(f"refusing non-regular file in source: {rel}")
            if rel in already:
                continue
            suffix = fp.suffix.lower()
            if suffix == ".json":
                kind = "json"
            elif suffix in TEXT_SUFFIXES:
                kind = "text"
            else:
                try:
                    raw = fp.read_bytes()
                except OSError as exc:
                    raise ArchiveError(f"cannot read {rel}: {exc}") from exc
                if b"\x00" in raw:
                    kind = "raw"
                else:
                    try:
                        raw.decode("utf-8")
                        kind = "text"
                    except UnicodeDecodeError:
                        kind = "raw"
            plan.append((rel, fp, kind))
    return plan


def prepare_payload(
    plan: List[Tuple[str, Path, str]],
    replacements: List[Tuple[str, str]],
    hostname: Optional[str],
) -> List[Tuple[str, bytes, str]]:
    payload: List[Tuple[str, bytes, str]] = []
    for rel, path, kind in plan:
        if not rel or rel.startswith("/") or ".." in Path(rel).parts:
            raise ArchiveError(f"unsafe relative path: {rel}")
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise ArchiveError(f"cannot read {rel}: {exc}") from exc
        if kind == "json":
            out = sanitize_json(data, rel, replacements, hostname)
            status = "sanitized-json"
        elif kind == "text":
            out = sanitize_text_file(data, rel, replacements, hostname)
            status = "sanitized-text"
        else:
            out = data
            status = "raw-binary"
        payload.append((rel, out, status))
    return payload


def build_manifest_entries(payload: List[Tuple[str, bytes, str]]) -> List[Dict[str, Any]]:
    entries = []
    for rel, data, status in sorted(payload, key=lambda item: item[0]):
        entries.append({
            "path": rel,
            "sha256": sha256_bytes(data),
            "size": len(data),
            "sanitization": status,
        })
    return entries


def write_archive(
    source: Path,
    dest: Path,
    payload: List[Tuple[str, bytes, str]],
    manifest_path: Path,
    manifest_name: str,
    kind: str,
    include_raw: bool,
    overwrite: bool,
) -> Dict[str, Any]:
    if dest.exists() and not overwrite:
        raise ArchiveError(f"destination already exists: {dest} (use --overwrite to replace)")
    if manifest_path.exists() and not overwrite:
        raise ArchiveError(f"manifest already exists: {manifest_path} (use --overwrite to replace)")

    payload_names = {rel for rel, _, _ in payload}
    archive_json_path = dest / "archive.json"
    if manifest_path == archive_json_path:
        raise ArchiveError("manifest path must not be archive.json")
    for rel in payload_names:
        if manifest_path == (dest / rel).resolve():
            raise ArchiveError(f"manifest path collides with archived file: {rel}")

    entries = build_manifest_entries(payload)
    manifest_text = "".join(f"{entry['sha256']}  {entry['path']}\n" for entry in entries)
    archive_doc = {
        "archive_version": ARCHIVE_VERSION,
        "kind": kind,
        "source_label": safe_label(source.name),
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "disclaimer": DISCLAIMER,
        "disclaimers": DISCLAIMERS,
        "include_raw": bool(include_raw),
        "sanitization": {
            "source_dir": "<SOURCE_DIR>",
            "repo_root": "<REPO_ROOT>",
            "home_dir": "<HOME_DIR>",
            "tmp_paths": "<TMP_PATH>/...",
            "hostname": "<HOST>",
            "measurements_altered": False,
        },
        "manifest": manifest_name,
        "files": entries,
    }
    archive_text = json.dumps(archive_doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n"

    dest.mkdir(parents=True, exist_ok=True)
    for rel, data, _ in payload:
        out = dest / rel
        if out.is_symlink():
            raise ArchiveError(f"refusing symlink destination file: {rel}")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(data)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(manifest_text, encoding="utf-8")
    archive_json_path.write_text(archive_text, encoding="utf-8")
    return archive_doc


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Archive/sanitize local P0 summary artifacts")
    parser.add_argument("--source-dir", default="", help="local P0 run directory (e.g. /tmp/p0-gate-...)")
    parser.add_argument(
        "--dest-dir",
        default="",
        help="archive directory (default: <repo>/testdata/bench/p0-archive-<source-label>)",
    )
    parser.add_argument("--manifest", default="", help="manifest.sha256 output path (default: <dest>/manifest.sha256)")
    parser.add_argument("--kind", choices=("auto", "gate", "slow-matrix", "runs"), default="auto")
    parser.add_argument("--include-raw", action="store_true", help="also copy non-summary per-case files/binaries")
    parser.add_argument("--overwrite", action="store_true", help="allow writing into an existing destination")
    parser.add_argument("--dry-run", action="store_true", help="validate and list planned files without writing")
    parser.add_argument("--self-test", action="store_true", help="run built-in checks in /tmp and exit")
    return parser.parse_args(argv)


def run_archive(args: argparse.Namespace) -> int:
    root = repo_root()
    if not args.source_dir:
        raise ArchiveError("--source-dir is required")
    raw_source = Path(args.source_dir).expanduser()
    if raw_source.is_symlink():
        raise ArchiveError(f"refusing symlink source directory: {raw_source}")
    if not raw_source.exists():
        raise ArchiveError(f"source directory does not exist: {raw_source}")
    source = raw_source.resolve()
    if not source.is_dir():
        raise ArchiveError(f"source path is not a directory: {source}")

    summary_path = source / "summary.json"
    if summary_path.is_symlink():
        raise ArchiveError("refusing symlink in source: summary.json")
    if not summary_path.is_file():
        raise ArchiveError("source directory must contain summary.json")
    summary_obj = parse_json_bytes(summary_path.read_bytes(), "summary.json")
    kind = detect_kind(source, args.kind, summary_obj)
    if kind == "runs":
        validate_runs_summary(summary_obj)
    if kind == "gate":
        allowed = GATE_FILES
    elif kind == "slow-matrix":
        allowed = SLOW_FILES
    else:
        allowed = RUNS_FILES

    dest = resolve_dest(args.dest_dir, source, root)
    manifest_path = resolve_manifest_path(args.manifest, dest, root)
    manifest_name = (
        manifest_path.relative_to(dest).as_posix()
        if dest == manifest_path or dest in manifest_path.parents
        else manifest_path.name
    )

    if dest.exists() and not args.overwrite:
        raise ArchiveError(f"destination already exists: {dest} (use --overwrite to replace)")
    if dest.exists() and dest.is_symlink():
        raise ArchiveError(f"destination is a symlink: {dest}")
    if dest.exists() and not dest.is_dir():
        raise ArchiveError(f"destination exists and is not a directory: {dest}")

    plan = collect_standard_files(source, allowed)
    if args.include_raw:
        plan.extend(collect_raw_files(source, {rel for rel, _, _ in plan}))

    replacements = build_replacements(source, root)
    hostname = current_hostname()
    payload = prepare_payload(plan, replacements, hostname)

    if args.dry_run:
        print(f"DRY-RUN kind={kind} source={safe_label(source.name)} dest={dest}")
        for rel, _, status in sorted(payload, key=lambda item: item[0]):
            print(f"DRY-RUN copy {rel} ({status})")
        print(f"DRY-RUN manifest {manifest_path} ({len(payload)} files)")
        print(f"DRY-RUN archive {dest / 'archive.json'}")
        return 0

    doc = write_archive(
        source=source,
        dest=dest,
        payload=payload,
        manifest_path=manifest_path,
        manifest_name=manifest_name,
        kind=kind,
        include_raw=args.include_raw,
        overwrite=args.overwrite,
    )
    print(f"archived {len(payload)} files ({kind}) to {dest}")
    print(f"manifest {manifest_path} ({len(doc['files'])} entries)")
    print(f"archive metadata {dest / 'archive.json'}")
    return 0


def _capture_main(argv: List[str]) -> Tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = main(argv)
        except SystemExit as exc:
            rc = int(exc.code) if isinstance(exc.code, int) else 1
    return rc, out.getvalue(), err.getvalue()


def _write_gate_fixture(source: Path, root: Path, hostname: Optional[str]) -> None:
    source.mkdir(parents=True)
    summary = {
        "generated_at": "2027-01-01T07:00:03Z",
        "status": "PASS",
        "required_targets": ["default-1000"],
        "repo_root": str(root),
        "paths": {
            "source": str(source),
            "scenario": str(source / "scenarios" / "default-1000"),
            "other_tmp": "/tmp/p0-gate-other/bin/loadtest",
        },
        "host": hostname or "unknown-host",
        "metrics": {"echo_p99_ms": 49.75, "echo_p95_ms": 24.9, "server_goroutines_peak": 20009},
    }
    (source / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    (source / "report.md").write_text(
        "# Gate report\n\n"
        f"- source: `{source}`\n"
        "- loadtest: `/tmp/p0-gate-other/bin/loadtest`\n"
        "- echo_p99_ms: 49.75\n",
        encoding="utf-8",
    )
    (source / "metrics.csv").write_text(
        "id,target,status,echo_p99_ms\ndefault-1000,1000,PASS,49.75\n", encoding="utf-8"
    )
    (source / "hardware.json").write_text(
        json.dumps({"cpu_model": "Example CPU", "cpu_count": 4, "note": f"at {source}"}) + "\n",
        encoding="utf-8",
    )
    (source / "hardware.txt").write_text("cpu=Example CPU\ncores=4\n", encoding="utf-8")
    (source / "ignored.txt").write_text("should not be copied\n", encoding="utf-8")
    raw_dir = source / "scenarios" / "default-1000"
    raw_dir.mkdir(parents=True)
    (raw_dir / "result.json").write_text(
        json.dumps({"status": "PASS", "dir": str(raw_dir), "echo_p99_ms": 49.75}) + "\n",
        encoding="utf-8",
    )
    (raw_dir / "driver.log").write_text(f"driver at {raw_dir}\n", encoding="utf-8")
    bin_dir = source / "bin"
    bin_dir.mkdir()
    (bin_dir / "loadtest").write_bytes(b"\x00\x01BINARY-PAYLOAD\xff")


def _write_slow_fixture(source: Path) -> None:
    source.mkdir(parents=True)
    summary = {
        "generated_at": "2027-01-01T07:24:08Z",
        "repo_root": "/data/code/git/ws",
        "output_dir": str(source),
        "loadtest_bin": "/tmp/p0-gate-other/bin/loadtest",
        "params": {"clients": 1000},
        "summary": {"total": 1, "passed": 1, "failed": 0},
        "comparisons": [],
        "cases": [{"id": "r00-w1", "status": "PASS", "paths": {"dir": str(source / "r00-w1")}}],
    }
    (source / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    (source / "report.md").write_text(f"# Slow matrix\n\n- output_dir: `{source}`\n", encoding="utf-8")
    (source / "r00-w1").mkdir()
    (source / "r00-w1" / "driver.txt").write_text("raw case\n", encoding="utf-8")


def _write_runs_fixture(source: Path, root: Path, hostname: Optional[str]) -> Dict[str, Any]:
    source.mkdir(parents=True)
    disclaimer = (
        "Local loopback command orchestration only; NOT external review, "
        "certification, or sign-off. This harness does not by itself complete P0."
    )
    summary = {
        "tool": "p0_baseline_runs.py",
        "schema_version": 1,
        "mode": "execute",
        "generated_at": "2027-01-01T09:00:00Z",
        "finished_at": "2027-01-01T09:00:00Z",
        "disclaimer": disclaimer,
        "disclaimers": [
            disclaimer,
            "Real results must be archived/sanitized via .github/scripts/p0_baseline_archive.py before being referenced as repository artifacts.",
        ],
        "p0_completion_claimed": False,
        "environment": {"repo_root": str(root), "host": hostname or "unknown-host"},
        "parameters": {
            "rounds": 2,
            "targets": [10000],
            "output_dir": str(source),
            "loadtest_bin": "/tmp/p0-gate-other/bin/loadtest",
        },
        "plan": [
            {
                "round": 1,
                "kind": "perf_gate",
                "output_dir": str(source / "round-01"),
                "argv": [
                    "/usr/bin/python3",
                    str(root / ".github/scripts/run_perf_gate.py"),
                    "--repo-root",
                    str(root),
                    "--output-dir",
                    str(source / "round-01"),
                ],
                "command": f"/usr/bin/python3 {root}/.github/scripts/run_perf_gate.py --output-dir {source}/round-01",
            }
        ],
        "results": [
            {
                "round": 1,
                "kind": "perf_gate",
                "returncode": 0,
                "timed_out": False,
                "status": "exit0",
                "duration_seconds": 16.5,
                "output_dir": str(source / "round-01"),
                "log_path": str(source / "logs" / "round-01-perf-gate.log"),
                "output_tail": "PASS errors=0",
            }
        ],
        "summary": {
            "total_commands_planned": 1,
            "total_commands_run": 1,
            "exit_zero_commands": 1,
            "failed_commands": 0,
            "timed_out_commands": 0,
            "all_commands_exit_zero": True,
            "rounds_planned": 1,
            "rounds_gate_exit_zero": 1,
        },
    }
    (source / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    (source / "report.md").write_text(f"# Runs report\n\n- output_dir: `{source}`\n", encoding="utf-8")
    (source / "ignored.txt").write_text("should not be copied\n", encoding="utf-8")
    round_dir = source / "round-01"
    round_dir.mkdir()
    (round_dir / "summary.json").write_text(
        json.dumps({"status": "PASS", "dir": str(round_dir)}) + "\n", encoding="utf-8"
    )
    logs_dir = source / "logs"
    logs_dir.mkdir()
    (logs_dir / "round-01-perf-gate.log").write_text(f"log at {logs_dir}\n", encoding="utf-8")
    return summary


def self_test() -> None:
    root = repo_root()
    assert (root / "go.mod").is_file(), "repo root detection failed"
    hostname = current_hostname()

    with tempfile.TemporaryDirectory(prefix="p0-archive-selftest-") as tmp:
        tmp_path = Path(tmp)
        source = tmp_path / "p0-gate-selftest"
        _write_gate_fixture(source, root, hostname)
        dest = tmp_path / "archive-gate"

        # Basic archive: only allow-listed files plus manifest/archive.json.
        rc, out, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(dest),
        ])
        assert rc == 0, f"archive failed: {err}"
        assert "archived 5 files" in out, out
        files = sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file())
        expected = sorted(list(GATE_FILES) + ["archive.json", "manifest.sha256"])
        assert files == expected, f"unexpected archive files: {files}"
        assert not (dest / "scenarios").exists()
        assert not (dest / "bin").exists()
        assert not (dest / "ignored.txt").exists()

        summary_data = json.loads((dest / "summary.json").read_text(encoding="utf-8"))
        assert summary_data["metrics"]["echo_p99_ms"] == 49.75
        assert summary_data["metrics"]["server_goroutines_peak"] == 20009
        assert summary_data["repo_root"] == "<REPO_ROOT>"
        assert summary_data["paths"]["source"] == "<SOURCE_DIR>"
        assert summary_data["paths"]["scenario"] == "<SOURCE_DIR>/scenarios/default-1000"
        assert summary_data["paths"]["other_tmp"] == "<TMP_PATH>/p0-gate-other/bin/loadtest"
        if hostname:
            assert summary_data["host"] == "<HOST>"

        for p in dest.rglob("*"):
            if not p.is_file():
                continue
            text = p.read_text(encoding="utf-8")
            assert str(source) not in text, f"source path leaked in {p.name}"
            assert str(root) not in text, f"repo path leaked in {p.name}"
            assert "/tmp/" not in text, f"/tmp path leaked in {p.name}"
            if hostname:
                assert hostname not in text, f"hostname leaked in {p.name}"

        # Manifest must list relative filenames + exact hashes of payload files.
        manifest_lines = (dest / "manifest.sha256").read_text(encoding="utf-8").splitlines()
        parsed_manifest: Dict[str, str] = {}
        for line in manifest_lines:
            digest, rel = line.split("  ", 1)
            assert rel == Path(rel).as_posix() and not rel.startswith("/")
            assert ".." not in Path(rel).parts
            parsed_manifest[rel] = digest
        assert sorted(parsed_manifest) == sorted(GATE_FILES)
        for rel, digest in parsed_manifest.items():
            assert sha256_bytes((dest / rel).read_bytes()) == digest

        archive_doc = json.loads((dest / "archive.json").read_text(encoding="utf-8"))
        assert archive_doc["kind"] == "gate"
        assert archive_doc["source_label"] == "p0-gate-selftest"
        assert DISCLAIMER in archive_doc["disclaimers"]
        assert archive_doc["disclaimer"] == DISCLAIMER
        assert archive_doc["include_raw"] is False
        assert sorted(entry["path"] for entry in archive_doc["files"]) == sorted(GATE_FILES)
        for entry in archive_doc["files"]:
            assert entry["sha256"] == parsed_manifest[entry["path"]]
            assert entry["size"] == (dest / entry["path"]).stat().st_size

        # Existing destination must be refused unless --overwrite is explicit.
        rc, _, err = _capture_main(["--source-dir", str(source), "--dest-dir", str(dest)])
        assert rc != 0 and "already exists" in err, err
        rc, _, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(dest), "--overwrite",
        ])
        assert rc == 0, err

        # Dry-run must not create destination.
        dry_dest = tmp_path / "dry-dest"
        rc, out, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(dry_dest), "--dry-run",
        ])
        assert rc == 0, err
        assert "DRY-RUN" in out and "summary.json" in out
        assert not dry_dest.exists()

        # Custom manifest path.
        custom_dest = tmp_path / "custom-dest"
        custom_manifest = tmp_path / "custom-manifest.sha256"
        rc, _, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(custom_dest),
            "--manifest", str(custom_manifest),
        ])
        assert rc == 0, err
        assert custom_manifest.is_file()
        assert (custom_dest / "archive.json").is_file()
        assert not (custom_dest / "manifest.sha256").exists()

        # Include-raw copies raw files, sanitizes text/JSON, preserves binaries.
        raw_dest = tmp_path / "raw-dest"
        rc, _, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(raw_dest), "--include-raw",
        ])
        assert rc == 0, err
        assert (raw_dest / "scenarios" / "default-1000" / "result.json").is_file()
        raw_summary = json.loads(
            (raw_dest / "scenarios" / "default-1000" / "result.json").read_text(encoding="utf-8")
        )
        assert raw_summary["dir"] == "<SOURCE_DIR>/scenarios/default-1000"
        assert raw_summary["echo_p99_ms"] == 49.75
        assert b"\x00\x01BINARY-PAYLOAD\xff" == (raw_dest / "bin" / "loadtest").read_bytes()
        raw_archive = json.loads((raw_dest / "archive.json").read_text(encoding="utf-8"))
        assert raw_archive["include_raw"] is True

        # Slow-matrix kind detection and allow list.
        slow_source = tmp_path / "p0-slow-matrix"
        _write_slow_fixture(slow_source)
        slow_dest = tmp_path / "slow-dest"
        rc, out, err = _capture_main([
            "--source-dir", str(slow_source), "--dest-dir", str(slow_dest),
        ])
        assert rc == 0, err
        assert "slow-matrix" in out
        slow_files = sorted(p.relative_to(slow_dest).as_posix() for p in slow_dest.rglob("*") if p.is_file())
        assert slow_files == sorted(["summary.json", "report.md", "archive.json", "manifest.sha256"])
        slow_doc = json.loads((slow_dest / "archive.json").read_text(encoding="utf-8"))
        assert slow_doc["kind"] == "slow-matrix"
        slow_summary = json.loads((slow_dest / "summary.json").read_text(encoding="utf-8"))
        assert slow_summary["output_dir"] == "<SOURCE_DIR>"
        assert slow_summary["loadtest_bin"] == "<TMP_PATH>/p0-gate-other/bin/loadtest"
        assert slow_summary["cases"][0]["paths"]["dir"] == "<SOURCE_DIR>/r00-w1"

        # Multi-round runs summary: auto-detected, allow-listed, sanitized, disclaimer preserved.
        runs_source = tmp_path / "p0-runs-selftest"
        runs_summary = _write_runs_fixture(runs_source, root, hostname)
        runs_dest = tmp_path / "runs-dest"
        rc, out, err = _capture_main([
            "--source-dir", str(runs_source), "--dest-dir", str(runs_dest),
        ])
        assert rc == 0, err
        assert "kind=runs" in out or "runs" in out
        runs_files = sorted(
            p.relative_to(runs_dest).as_posix() for p in runs_dest.rglob("*") if p.is_file()
        )
        assert runs_files == sorted(
            ["summary.json", "report.md", "archive.json", "manifest.sha256"]
        ), f"unexpected runs archive files: {runs_files}"
        assert not (runs_dest / "round-01").exists()
        assert not (runs_dest / "logs").exists()
        assert not (runs_dest / "ignored.txt").exists()

        for p in runs_dest.rglob("*"):
            if not p.is_file():
                continue
            text = p.read_text(encoding="utf-8")
            assert str(runs_source) not in text, f"source path leaked in {p.name}"
            assert str(root) not in text, f"repo path leaked in {p.name}"
            assert "/tmp/" not in text, f"/tmp path leaked in {p.name}"
            assert "/usr/bin/python3" not in text, f"abs path leaked in {p.name}"
            if hostname:
                assert hostname not in text, f"hostname leaked in {p.name}"

        runs_archived = json.loads((runs_dest / "summary.json").read_text(encoding="utf-8"))
        assert runs_archived["mode"] == "execute"
        assert runs_archived["p0_completion_claimed"] is False
        assert runs_archived["disclaimer"] == runs_summary["disclaimer"]
        assert runs_archived["disclaimers"] == runs_summary["disclaimers"]
        assert runs_archived["environment"]["repo_root"] == "<REPO_ROOT>"
        assert runs_archived["parameters"]["output_dir"] == "<SOURCE_DIR>"
        assert runs_archived["parameters"]["loadtest_bin"] == (
            "<TMP_PATH>/p0-gate-other/bin/loadtest"
        )
        assert runs_archived["results"][0]["output_dir"] == "<SOURCE_DIR>/round-01"
        assert runs_archived["results"][0]["log_path"] == (
            "<SOURCE_DIR>/logs/round-01-perf-gate.log"
        )
        assert runs_archived["plan"][0]["argv"][0] == "<ABS_PATH>"
        runs_manifest = (runs_dest / "manifest.sha256").read_text(encoding="utf-8").splitlines()
        assert sorted(line.split("  ", 1)[1] for line in runs_manifest) == sorted(
            ["summary.json", "report.md"]
        )
        for line in runs_manifest:
            digest, rel = line.split("  ", 1)
            assert sha256_bytes((runs_dest / rel).read_bytes()) == digest
        runs_doc = json.loads((runs_dest / "archive.json").read_text(encoding="utf-8"))
        assert runs_doc["kind"] == "runs"
        assert runs_doc["disclaimer"] == DISCLAIMER
        assert DISCLAIMER in runs_doc["disclaimers"]
        assert runs_doc["include_raw"] is False
        assert sorted(entry["path"] for entry in runs_doc["files"]) == sorted(
            ["summary.json", "report.md"]
        )

        # Forced --kind runs is accepted.
        forced_runs_dest = tmp_path / "forced-runs-dest"
        rc, out, err = _capture_main([
            "--source-dir", str(runs_source), "--dest-dir", str(forced_runs_dest),
            "--kind", "runs", "--dry-run",
        ])
        assert rc == 0, err
        assert "kind=runs" in out
        assert not forced_runs_dest.exists()

        # Multi-round failed summary is refused without writing destination.
        failed_runs_source = tmp_path / "p0-runs-failed"
        _write_runs_fixture(failed_runs_source, root, hostname)
        failed_summary = json.loads(
            (failed_runs_source / "summary.json").read_text(encoding="utf-8")
        )
        failed_summary["results"][0]["returncode"] = 1
        failed_summary["results"][0]["status"] = "failed"
        failed_summary["summary"]["all_commands_exit_zero"] = False
        failed_summary["summary"]["failed_commands"] = 1
        (failed_runs_source / "summary.json").write_text(
            json.dumps(failed_summary, indent=2) + "\n", encoding="utf-8"
        )
        failed_runs_dest = tmp_path / "failed-runs-dest"
        rc, _, err = _capture_main([
            "--source-dir", str(failed_runs_source), "--dest-dir", str(failed_runs_dest),
        ])
        assert rc != 0 and "failed multi-round summary" in err, err
        assert not failed_runs_dest.exists()

        # A summary claiming P0 completion is refused.
        claim_runs_source = tmp_path / "p0-runs-claim"
        _write_runs_fixture(claim_runs_source, root, hostname)
        claim_summary = json.loads(
            (claim_runs_source / "summary.json").read_text(encoding="utf-8")
        )
        claim_summary["p0_completion_claimed"] = True
        (claim_runs_source / "summary.json").write_text(
            json.dumps(claim_summary, indent=2) + "\n", encoding="utf-8"
        )
        claim_runs_dest = tmp_path / "claim-runs-dest"
        rc, _, err = _capture_main([
            "--source-dir", str(claim_runs_source), "--dest-dir", str(claim_runs_dest),
        ])
        assert rc != 0 and "p0_completion_claimed" in err, err
        assert not claim_runs_dest.exists()

        # Timed-out multi-round command is refused.
        timeout_runs_source = tmp_path / "p0-runs-timeout"
        _write_runs_fixture(timeout_runs_source, root, hostname)
        timeout_summary = json.loads(
            (timeout_runs_source / "summary.json").read_text(encoding="utf-8")
        )
        timeout_summary["results"][0]["timed_out"] = True
        (timeout_runs_source / "summary.json").write_text(
            json.dumps(timeout_summary, indent=2) + "\n", encoding="utf-8"
        )
        timeout_runs_dest = tmp_path / "timeout-runs-dest"
        rc, _, err = _capture_main([
            "--source-dir", str(timeout_runs_source), "--dest-dir", str(timeout_runs_dest),
        ])
        assert rc != 0 and "timed out" in err, err
        assert not timeout_runs_dest.exists()

        # Missing source fails.
        rc, _, err = _capture_main([
            "--source-dir", str(tmp_path / "missing"), "--dest-dir", str(tmp_path / "x1"),
        ])
        assert rc != 0, err
        assert not (tmp_path / "x1").exists()

        # Incomplete path traversal / repo root destination fails.
        rc, _, err = _capture_main(["--source-dir", str(source), "--dest-dir", "."])
        assert rc != 0 and "repository root" in err, err

        # Destination inside source fails.
        rc, _, err = _capture_main([
            "--source-dir", str(source), "--dest-dir", str(source / "nested-out"),
        ])
        assert rc != 0 and "inside source" in err, err
        assert not (source / "nested-out").exists()

        # Malformed JSON fails without writing destination.
        bad_json = tmp_path / "bad-json"
        bad_json.mkdir()
        (bad_json / "summary.json").write_text("{not json", encoding="utf-8")
        rc, _, err = _capture_main([
            "--source-dir", str(bad_json), "--dest-dir", str(tmp_path / "x2"),
        ])
        assert rc != 0 and "invalid JSON" in err, err
        assert not (tmp_path / "x2").exists()

        # Symlink in source is refused.
        sym_source = tmp_path / "sym-source"
        _write_gate_fixture(sym_source, root, hostname)
        outside = tmp_path / "outside-secret.txt"
        outside.write_text("outside\n", encoding="utf-8")
        (sym_source / "metrics.csv").unlink()
        (sym_source / "metrics.csv").symlink_to(outside)
        rc, _, err = _capture_main([
            "--source-dir", str(sym_source), "--dest-dir", str(tmp_path / "x3"),
        ])
        assert rc != 0 and "symlink" in err, err
        assert not (tmp_path / "x3").exists()

        # Obvious secret content is refused.
        secret_source = tmp_path / "secret-source"
        secret_source.mkdir()
        fake_token = "ghp_" + "A" * 30
        (secret_source / "summary.json").write_text(
            json.dumps({"status": "PASS", "scenarios": [], "note": fake_token}) + "\n", encoding="utf-8"
        )
        rc, _, err = _capture_main([
            "--source-dir", str(secret_source), "--dest-dir", str(tmp_path / "x4"),
        ])
        assert rc != 0 and "possible secret" in err, err
        assert fake_token not in err
        assert not (tmp_path / "x4").exists()

        # Source missing summary.json fails.
        no_summary = tmp_path / "no-summary"
        no_summary.mkdir()
        (no_summary / "report.md").write_text("# hi\n", encoding="utf-8")
        rc, _, err = _capture_main([
            "--source-dir", str(no_summary), "--dest-dir", str(tmp_path / "x5"),
        ])
        assert rc != 0 and "summary.json" in err, err

    print("P0-BASELINE-ARCHIVE SELF-TEST OK")


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    try:
        if args.self_test:
            self_test()
            return 0
        return run_archive(args)
    except ArchiveError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
