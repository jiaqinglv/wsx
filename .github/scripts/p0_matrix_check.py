#!/usr/bin/env python3
"""Repository-side consistency checks for the P0 validation matrix doc.

Verifies that the P0 state-machine validation matrix document:
  - only references Test* functions that exist as `func <name>(` in some
    `*_test.go` under the repository;
  - contains only relative Markdown links that resolve to existing files;
  - contains the required sections/commands and P0 test file names;
  - has its companion threshold review packet present.

This is a documentation/test-mapping consistency aid only. It does not
execute tests, does not judge draft/TBD/NOT EXECUTED markers as failures,
and is not external review or sign-off evidence.

Usage:
  python3 .github/scripts/p0_matrix_check.py
  python3 .github/scripts/p0_matrix_check.py --repo-root PATH
  python3 .github/scripts/p0_matrix_check.py --self-test
"""

from __future__ import annotations

import argparse
import re
import sys
import tempfile
from pathlib import Path
from typing import Iterable, List, Set

MATRIX_DOC = "docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md"
THRESHOLD_DOC = "docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md"

REQUIRED_SECTIONS = (
    "## 6",
)
REQUIRED_DOC_SUBSTRINGS = (
    "go test -tags ws_faultinject",
)
REQUIRED_P0_TEST_FILES = (
    "connect/p0_state_machine_edges_test.go",
    "connect/p0_state_machine_model_test.go",
    "connect/p0_short_write_faultinject_test.go",
    "connect/p0_short_write_sweep_faultinject_test.go",
    "connect/p0_write_ownership_test.go",
    "connect/p0_wire_capture_test.go",
    "connect/p0_wire_fragmentation_test.go",
    "connect/p0_state_space_model_test.go",
    "connect/p0_payload_timeout_faultinject_test.go",
    "connect/p0_custom_conn_test.go",
    "connect/p0_wire_loss_retransmit_test.go",
    "connect/p0_callback_reentry_faultinject_test.go",
    "connect/p0_owner_gid_stress_test.go",
    "connect/p0_payload_full_sweep_faultinject_test.go",
    "connect/p0_multiconn_interleave_test.go",
    "connect/p0_writer_callback_guard_test.go",
    "connect/p0_payload_tls_full_sweep_faultinject_test.go",
    "connect/p0_syscall_conn_test.go",
    "connect/p0_multiconn_faultinject_test.go",
    "connect/p0_slow_consumer_matrix_test.go",
    "connect/p0_payload_large_sweep_faultinject_test.go",
    "connect/p0_close_drain_race_test.go",
    "connect/p0_reconnect_faultinject_test.go",
    "p0_server_stop_faultinject_test.go",
    "connect/p0_payload_all_sizes_sweep_faultinject_test.go",
    "connect/p0_payload_129plus_tls_combo_faultinject_test.go",
    "connect/p0_state_space_combined_test.go",
)

TEST_NAME_RE = re.compile(r"(?<![A-Za-z0-9_])Test[A-Z][A-Za-z0-9_]+")
FUNC_DEF_RE = re.compile(r"\bfunc\s+(Test[A-Z][A-Za-z0-9_]*)\s*\(")
INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
FENCED_CODE_RE = re.compile(r"(?ms)^[ \t]*(```+|~~~+)[^\n]*\n.*?^[ \t]*\1[ \t]*$")
MD_LINK_RE = re.compile(r"\[[^\]\n]*\]\(\s*(<[^>\n]+>|[^)\n]+?)\s*\)")
COMMAND_PREFIXES = ("go test", "go run", "python3 ", "python ")


def strip_fenced_code(text: str) -> str:
    return FENCED_CODE_RE.sub("", text)


def extract_inline_code_tokens(text: str) -> List[str]:
    return INLINE_CODE_RE.findall(strip_fenced_code(text))


def extract_test_refs(text: str) -> List[str]:
    """Extract referenced Test* function names from inline code spans.

    Ignores fenced code blocks, command invocations (e.g. `go test -run 'TestP0'`),
    and wildcard patterns (e.g. `TestP0ShortWrite*`). A path-prefixed token such
    as `internal/protocol/TestName` yields TestName.
    """
    names: Set[str] = set()
    for token in extract_inline_code_tokens(text):
        stripped = token.strip()
        if stripped.startswith(COMMAND_PREFIXES):
            continue
        for match in TEST_NAME_RE.finditer(token):
            tail = token[match.end():]
            if tail.startswith("*"):
                continue
            names.add(match.group(0))
    return sorted(names)


def extract_relative_link_targets(text: str) -> List[str]:
    """Extract local relative Markdown link targets, ignoring code and external links."""
    cleaned = INLINE_CODE_RE.sub("", strip_fenced_code(text))
    targets: List[str] = []
    for match in MD_LINK_RE.finditer(cleaned):
        raw = match.group(1).strip()
        if raw.startswith("<") and raw.endswith(">"):
            target = raw[1:-1].strip()
        else:
            target = raw.split()[0] if raw else ""
        if not target:
            continue
        lower = target.lower()
        if lower.startswith("#") or target.startswith("/"):
            continue
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", target):
            continue
        path_part = target.split("#", 1)[0].split("?", 1)[0]
        if not path_part:
            continue
        targets.append(path_part)
    return targets


def collect_test_functions(root: Path) -> Set[str]:
    functions: Set[str] = set()
    for path in root.rglob("*_test.go"):
        if not path.is_file():
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for match in FUNC_DEF_RE.finditer(content):
            functions.add(match.group(1))
    return functions


def _iter_unique(items: Iterable[str]) -> List[str]:
    seen: Set[str] = set()
    result: List[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def check_repo(root: Path) -> List[str]:
    issues: List[str] = []
    matrix_path = root / MATRIX_DOC
    threshold_path = root / THRESHOLD_DOC

    if not matrix_path.is_file():
        return [f"missing matrix document: {MATRIX_DOC}"]

    text = matrix_path.read_text(encoding="utf-8", errors="replace")

    if not threshold_path.is_file():
        issues.append(f"missing threshold review packet: {THRESHOLD_DOC}")

    for section in REQUIRED_SECTIONS:
        pattern = re.compile(r"(?m)^" + re.escape(section) + r"(?:[.\s]|$)")
        if not pattern.search(text):
            issues.append(f"missing required matrix section: {section}")

    for needle in REQUIRED_DOC_SUBSTRINGS:
        if needle not in text:
            issues.append(f"missing required matrix command/reference: {needle}")

    for rel in REQUIRED_P0_TEST_FILES:
        if rel not in text:
            issues.append(f"matrix doc does not mention required P0 test file: {rel}")
        if not (root / rel).is_file():
            issues.append(f"missing P0 test file: {rel}")

    functions = collect_test_functions(root)
    missing_tests = [name for name in extract_test_refs(text) if name not in functions]
    for name in missing_tests:
        issues.append(f"referenced test function not found in *_test.go: {name}")

    for target in _iter_unique(extract_relative_link_targets(text)):
        resolved = (matrix_path.parent / target).resolve()
        if not resolved.is_file():
            issues.append(f"broken relative Markdown link in {MATRIX_DOC}: {target}")

    return issues


def self_test() -> None:
    # Test reference extraction rules.
    sample_doc = (
        "`TestAlpha` `TestP0StateModelSyncOpExhaustive` "
        "`internal/protocol/TestCodecGoldenFrameInteropMatrix` "
        "`go test ./connect -run 'TestP0' -count=1` `TestP0ShortWrite*` "
        "`Test*`\n"
        "```\n`TestInsideFence` [bad](missing-in-fence.md)\n```\n"
        "[ok](ok.md) [web](https://example.com/x) [anchor](#section) "
        "[abs](/tmp/absolute.md) [frag](ok.md#part)\n"
        "`[inline](missing-inline.md)`\n"
    )
    refs = extract_test_refs(sample_doc)
    assert refs == [
        "TestAlpha",
        "TestCodecGoldenFrameInteropMatrix",
        "TestP0StateModelSyncOpExhaustive",
    ], refs
    links = extract_relative_link_targets(sample_doc)
    assert links == ["ok.md", "ok.md"], links

    # Build a minimal temporary repository and validate both pass/fail paths.
    with tempfile.TemporaryDirectory(prefix="p0-matrix-check-", dir="/tmp") as tmp:
        root = Path(tmp)
        matrix_path = root / MATRIX_DOC
        threshold_path = root / THRESHOLD_DOC
        matrix_path.parent.mkdir(parents=True, exist_ok=True)
        threshold_path.parent.mkdir(parents=True, exist_ok=True)

        test_file = root / "connect" / "p0_sample_test.go"
        test_file.parent.mkdir(parents=True, exist_ok=True)
        test_file.write_text(
            "package connect\n\nfunc TestAlpha(t *testing.T) {}\n"
            "func TestP0StateModelSyncOpExhaustive(t *testing.T) {}\n"
            "func TestCodecGoldenFrameInteropMatrix(t *testing.T) {}\n",
            encoding="utf-8",
        )
        for rel in REQUIRED_P0_TEST_FILES:
            path = root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("package connect\n", encoding="utf-8")
        threshold_path.write_text("# threshold packet\n", encoding="utf-8")
        (matrix_path.parent / "ok.md").write_text("# ok\n", encoding="utf-8")

        valid_doc = (
            "# matrix (draft, TBD, NOT EXECUTED)\n"
            "`TestAlpha` `TestP0StateModelSyncOpExhaustive` "
            "`internal/protocol/TestCodecGoldenFrameInteropMatrix` "
            "`go test ./connect -run 'TestP0' -count=1` `TestP0ShortWrite*`\n"
            "`go test -tags ws_faultinject -race ./...`\n"
            "Links: [ok](ok.md), [threshold](p0_threshold_review_packet_2027-01-01.md), "
            "[web](https://example.com), [anchor](#x), [abs](/abs.md).\n"
            "```\n`TestMissingInsideFence` [x](missing-in-fence.md)\n```\n"
            + "\n".join(REQUIRED_P0_TEST_FILES)
            + "\n\n## 6. remaining gaps\n"
        )
        matrix_path.write_text(valid_doc, encoding="utf-8")
        assert check_repo(root) == [], check_repo(root)

        # Draft/non-approved markers must not fail; real stale references must.
        broken_doc = (
            valid_doc
            + "\n`TestDefinitelyDoesNotExistXYZ`\n"
            + "[broken](missing-file.md)\n"
        )
        broken_doc = broken_doc.replace("## 6. remaining gaps\n", "")
        matrix_path.write_text(broken_doc, encoding="utf-8")
        issues = check_repo(root)
        joined = "\n".join(issues)
        assert "TestDefinitelyDoesNotExistXYZ" in joined, issues
        assert "missing-file.md" in joined, issues
        assert "missing required matrix section: ## 6" in joined, issues
        assert "go test -tags ws_faultinject" not in joined, issues

        threshold_path.unlink()
        matrix_path.write_text(valid_doc, encoding="utf-8")
        issues = check_repo(root)
        assert any(THRESHOLD_DOC in issue for issue in issues), issues

    print("P0-MATRIX-CHECK SELF-TEST OK")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Check P0 validation matrix doc consistency")
    parser.add_argument("--repo-root", default="", help="repository root (default: script parent repo)")
    parser.add_argument("--self-test", action="store_true", help="run built-in checks and exit")
    return parser.parse_args(argv)


def main(argv: List[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parents[2]
    issues = check_repo(root)
    if issues:
        for issue in issues:
            print(f"P0-MATRIX-CHECK FAIL: {issue}", file=sys.stderr)
        return 1
    print(
        "P0-MATRIX-CHECK OK: "
        f"{MATRIX_DOC} tests/links/sections/companion docs consistent"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
