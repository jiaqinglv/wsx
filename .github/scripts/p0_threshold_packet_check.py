#!/usr/bin/env python3
"""Repository-side consistency/governance checks for the P0 threshold review packet.

Verifies that docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md:
  - remains a draft packet (explicit DRAFT / 未批准 / 未签核 markers) and does not
    contain obvious PASS/GO/已批准/已签核 claims outside negated/prohibition wording;
  - contains T-01..T-09 threshold rows and the four-role table with blank
    signature/decision/date fields;
  - contains current lockgraph counts (119 节点/103 边/197 未解析) and blank/TBD
    threshold markers;
  - only uses relative Markdown links that resolve and has required companion docs;
  - contains the required evidence-index fields (commit/worktree/env/pinned
    commands/artifact checksums).

This is a consistency aid only. It never signs, approves, or executes anything.
Success output is explicitly draft-only and does not claim sign-off.

Usage:
  python3 .github/scripts/p0_threshold_packet_check.py
  python3 .github/scripts/p0_threshold_packet_check.py --repo-root PATH
  python3 .github/scripts/p0_threshold_packet_check.py --self-test
"""

from __future__ import annotations

import argparse
import re
import sys
import tempfile
from pathlib import Path
from typing import List, Optional, Tuple

PACKET_DOC = "docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md"
PACKET_DIR = "docs/performance/design_reviews"

REQUIRED_DRAFT_MARKERS = ("DRAFT", "未批准", "未签核")

# The owner may explicitly sign all four roles under a documented role-merge
# exception, but only as conditional participation; this does not approve
# thresholds or authorize default/P4 changes.
ALLOWED_SIGNER = "负责人（用户本人）"
ALLOWED_DECISION_PREFIX = "有条件同意"

REQUIRED_THRESHOLD_IDS = tuple(f"T-{i:02d}" for i in range(1, 10))
REQUIRED_ROLES = ("设计负责人", "实现负责人", "评审负责人", "发布负责人")

REQUIRED_COMPANION_DOCS = (
    "docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md",
    "docs/performance/design_reviews/p0_reproducible_baseline_2027-01-01.md",
    "docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md",
    "docs/performance/slo_decision_2026-12-29.md",
    "docs/performance/prf6c_signoff_template_2026-12-31.md",
    "docs/design/evidence_boundaries_2026-12-29.md",
)

REQUIRED_EVIDENCE_FIELDS = (
    "commit_head",
    "worktree_diff_hash",
    "environment_manifest_command",
    "environment_manifest_path",
    "pinned_commands",
    "artifact_checksums",
)

CURRENT_COUNTS_TEXT = "119 节点/103 边/197 未解析"
CURRENT_COUNTS_RE = re.compile(r"当前[^\n]*119\s*节点/103\s*边/197\s*未解析")

# Obvious positive-claim tokens. Each occurrence must sit on a line that carries
# explicit negation/prohibition/draft wording (see ALLOWED_CLAIM_CONTEXT).
CLAIM_TOKEN_RE = re.compile(
    r"PASS|(?<![A-Za-z])GO(?![A-Za-z])|已批准|已签核|已通过|已签署|APPROVED|SIGNED"
)
ALLOWED_CLAIM_CONTEXT = (
    "非",
    "不得",
    "不允许",
    "禁止",
    "不构成",
    "不包含",
    "不预填",
    "未",
    "待填",
    "待评审",
    "空白",
    "草稿",
    "DRAFT",
    "draft",
    "TBD",
    "NOT EXECUTED",
    "No-Go",
    "no-go",
    "not ",
    "without",
)

INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
FENCED_CODE_RE = re.compile(r"(?ms)^[ \t]*(```+|~~~+)[^\n]*\n.*?^[ \t]*\1[ \t]*$")
MD_LINK_RE = re.compile(r"\[[^\]\n]*\]\(\s*(<[^>\n]+>|[^)\n]+?)\s*\)")


def strip_fenced_code(text: str) -> str:
    return FENCED_CODE_RE.sub("", text)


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


def _split_table_row(line: str) -> Optional[List[str]]:
    stripped = line.strip()
    if not stripped.startswith("|"):
        return None
    inner = stripped.strip("|")
    return [cell.strip() for cell in inner.split("|")]


def _table_rows(text: str) -> List[List[str]]:
    rows: List[List[str]] = []
    for line in strip_fenced_code(text).splitlines():
        if line.lstrip().startswith("|"):
            cells = _split_table_row(line)
            if cells:
                rows.append(cells)
    return rows


def _lines_with_line_numbers(text: str) -> List[Tuple[int, str]]:
    return list(enumerate(text.splitlines(), start=1))


def check_claim_wording(text: str, issues: List[str]) -> None:
    for lineno, line in _lines_with_line_numbers(text):
        for match in CLAIM_TOKEN_RE.finditer(line):
            token = match.group(0)
            if any(ctx in line for ctx in ALLOWED_CLAIM_CONTEXT):
                continue
            issues.append(
                f"positive claim token {token!r} without negated/draft context at line {lineno}"
            )


def check_packet_text(text: str, issues: List[str]) -> None:
    # Draft status markers.
    for marker in REQUIRED_DRAFT_MARKERS:
        if marker not in text:
            issues.append(f"missing draft/not-approved/not-signed marker: {marker}")

    # Prohibited claim wording only in negated/prohibition/draft context.
    check_claim_wording(text, issues)

    rows = _table_rows(text)

    # T-01..T-09 rows with blank confirmation/decision columns (last 5 cells).
    for tid in REQUIRED_THRESHOLD_IDS:
        matches = [cells for cells in rows if cells and cells[0] == tid]
        if not matches:
            issues.append(f"missing threshold row: {tid}")
            continue
        row = matches[0]
        if len(row) < 12:
            issues.append(f"threshold row {tid} has insufficient columns ({len(row)} < 12)")
            continue
        if any(cell for cell in row[7:12]):
            issues.append(f"threshold row {tid} has non-blank confirmation/decision cells")

    # Role table rows with blank signature/decision/date columns (cells 3..5).
    for role in REQUIRED_ROLES:
        matches = [cells for cells in rows if cells and cells[0] == role]
        if not matches:
            issues.append(f"missing role row: {role}")
            continue
        row = matches[0]
        if len(row) < 6:
            issues.append(f"role row {role} has insufficient columns ({len(row)} < 6)")
            continue
        signature, decision, date = row[3], row[4], row[5]
        if not signature and not decision and not date:
            continue
        if (
            signature == ALLOWED_SIGNER
            and decision.startswith(ALLOWED_DECISION_PREFIX)
            and date.strip()
        ):
            # Explicit owner role-merge exception: signed but conditional; still
            # not final approval or external sign-off.
            continue
        issues.append(
            f"role row {role} has non-blank signature/decision/date cells "
            f"(allowed only {ALLOWED_SIGNER!r} + {ALLOWED_DECISION_PREFIX!r})"
        )

    # Evidence index fields.
    for field in REQUIRED_EVIDENCE_FIELDS:
        if field not in text:
            issues.append(f"missing evidence index field: {field}")

    # Current lockgraph counts + blank/TBD threshold markers.
    if CURRENT_COUNTS_TEXT not in text:
        issues.append(f"missing current lockgraph counts: {CURRENT_COUNTS_TEXT}")
    else:
        if not any(CURRENT_COUNTS_RE.search(line) for line in text.splitlines()):
            issues.append(
                f"current lockgraph counts not marked as current worktree: {CURRENT_COUNTS_TEXT}"
            )
    if "proposed/TBD" not in text:
        issues.append("missing proposed/TBD threshold marker")
    if "待评审" not in text:
        issues.append("missing 待评审 threshold marker")
    if "空白" not in text:
        issues.append("missing 空白 (blank) field marker")


def check_repo(root: Path) -> List[str]:
    issues: List[str] = []
    packet_path = root / PACKET_DOC
    if not packet_path.is_file():
        return [f"missing threshold review packet: {PACKET_DOC}"]

    try:
        text = packet_path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        return [f"cannot read threshold review packet: {exc}"]

    check_packet_text(text, issues)

    # Required companion documents exist.
    for rel in REQUIRED_COMPANION_DOCS:
        if not (root / rel).is_file():
            issues.append(f"missing required companion document: {rel}")

    # Relative Markdown links resolve.
    seen = set()
    for target in extract_relative_link_targets(text):
        if target in seen:
            continue
        seen.add(target)
        resolved = (packet_path.parent / target).resolve()
        if not resolved.is_file():
            issues.append(f"broken relative Markdown link in {PACKET_DOC}: {target}")

    return issues


def _valid_packet_text() -> str:
    t_rows = [
        "| 编号 | 门禁项 | 基线 | 目标值 | SLO关系 | 方法 | 证据 | 设计确认 | 实现确认 | 评审确认 | 发布确认 | 最终决定 |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for tid in REQUIRED_THRESHOLD_IDS:
        t_rows.append(
            f"| {tid} | item | base | proposed/TBD 待评审 | rel | method | artifact | | | | | |"
        )
    role_rows = [
        "| 角色 | 职责 | 关键点 | 签字 | 决定 | 日期 |",
        "|---|---|---|---|---|---|",
    ]
    for role in REQUIRED_ROLES:
        role_rows.append(f"| {role} | duty | point | | | |")
    evidence_rows = [
        "| 字段 | 说明 | 填写值 |",
        "|---|---|---|",
    ]
    for field in REQUIRED_EVIDENCE_FIELDS:
        evidence_rows.append(f"| `{field}` | desc | |")

    return (
        "# P0 threshold packet\n"
        "状态：草稿（DRAFT）— 未批准 / 未签核；不得预填 PASS/GO/已批准/已签核。\n"
        f"当前工作树 {CURRENT_COUNTS_TEXT}；历史 100 节点/56 边/157 未解析仅作历史。\n"
        "阈值保持 proposed/TBD 待评审，签字字段空白待填。\n"
        "Links: "
        "[proposal](pf03_pf11_refactor_proposal_2027-01-01.md), "
        "[baseline](p0_reproducible_baseline_2027-01-01.md), "
        "[matrix](p0_state_machine_validation_matrix_2027-01-01.md), "
        "[slo](../slo_decision_2026-12-29.md), "
        "[prf6c](../prf6c_signoff_template_2026-12-31.md), "
        "[boundaries](../../design/evidence_boundaries_2026-12-29.md).\n\n"
        + "\n".join(t_rows)
        + "\n\n"
        + "\n".join(role_rows)
        + "\n\n"
        + "\n".join(evidence_rows)
        + "\n"
    )


def self_test() -> None:
    with tempfile.TemporaryDirectory(prefix="p0-threshold-check-", dir="/tmp") as tmp:
        root = Path(tmp)
        packet_path = root / PACKET_DOC
        packet_path.parent.mkdir(parents=True, exist_ok=True)
        for rel in REQUIRED_COMPANION_DOCS:
            path = root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("# companion\n", encoding="utf-8")

        valid = _valid_packet_text()
        packet_path.write_text(valid, encoding="utf-8")
        assert check_repo(root) == [], check_repo(root)

        def expect_issue(doc_text: str, needle: str) -> None:
            packet_path.write_text(doc_text, encoding="utf-8")
            issues = check_repo(root)
            assert any(needle in issue for issue in issues), (needle, issues)

        # Missing draft status markers.
        expect_issue(
            valid.replace("DRAFT", "PUBLISHED").replace("未批准", "批准").replace("未签核", "签核"),
            "missing draft/not-approved/not-signed marker",
        )

        # Positive PASS / GO / approved claims without negation context.
        expect_issue(valid + "\n评审结论：PASS\n", "positive claim token 'PASS'")
        expect_issue(valid + "\n结论：GO\n", "positive claim token 'GO'")
        expect_issue(valid + "\n状态：已批准\n", "positive claim token")
        expect_issue(valid + "\n状态：已签核\n", "positive claim token")
        # Negated wording must still pass.
        packet_path.write_text(valid + "\n说明：非 PASS，不得签核。\n", encoding="utf-8")
        assert check_repo(root) == [], check_repo(root)

        # Filled signature/decision cells.
        expect_issue(
            valid.replace(
                "| 设计负责人 | duty | point | | | |",
                "| 设计负责人 | duty | point | Alice | 同意 | 2027-01-01 |",
            ),
            "non-blank signature/decision/date",
        )
        # Owner role-merge conditional signature is accepted.
        owner_signed = valid.replace(
            "| 设计负责人 | duty | point | | | |",
            "| 设计负责人 | duty | point | 负责人（用户本人） | 有条件同意（阈值/证据补齐后生效） | 2027-01-01 |",
        )
        packet_path.write_text(owner_signed, encoding="utf-8")
        assert check_repo(root) == [], check_repo(root)

        # Filled threshold decision cell.
        lines = valid.splitlines()
        for idx, line in enumerate(lines):
            if line.startswith("| T-05 |"):
                lines[idx] = line[:-1] + "已同意 |"
                break
        expect_issue("\n".join(lines) + "\n", "T-05 has non-blank")

        # Missing threshold row.
        expect_issue(
            "\n".join(line for line in valid.splitlines() if not line.startswith("| T-09 |")) + "\n",
            "missing threshold row: T-09",
        )

        # Broken link.
        expect_issue(valid + "\n[broken](missing-file.md)\n", "broken relative Markdown link")

        # Missing evidence field.
        expect_issue(valid.replace("`artifact_checksums`", "`other_field`"), "missing evidence index field")

        # Missing / non-current lockgraph counts.
        expect_issue(
            valid.replace(CURRENT_COUNTS_TEXT, "100 节点/56 边/157 未解析"),
            "missing current lockgraph counts",
        )
        expect_issue(
            valid.replace("当前工作树 " + CURRENT_COUNTS_TEXT, CURRENT_COUNTS_TEXT),
            "not marked as current worktree",
        )

        # Missing threshold blank marker.
        expect_issue(valid.replace("proposed/TBD", "final"), "missing proposed/TBD threshold marker")

        # Missing companion doc.
        (root / REQUIRED_COMPANION_DOCS[3]).unlink()
        packet_path.write_text(valid, encoding="utf-8")
        issues = check_repo(root)
        assert any("missing required companion document" in issue for issue in issues), issues

    print("P0-THRESHOLD-PACKET-CHECK SELF-TEST OK")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Check P0 threshold review packet governance consistency")
    parser.add_argument("--repo-root", default="", help="repository root (default: script parent repo)")
    parser.add_argument("--self-test", action="store_true", help="run built-in temp-repo checks and exit")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parents[2]
    issues = check_repo(root)
    if issues:
        for issue in issues:
            print(f"P0-THRESHOLD-PACKET-CHECK FAIL: {issue}", file=sys.stderr)
        return 1
    print("P0-THRESHOLD-PACKET-CHECK OK (draft-only; no sign-off)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
