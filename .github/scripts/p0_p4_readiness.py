#!/usr/bin/env python3
"""Repository-side P4 deletion/default-switch readiness guard.

Reads the PF-03/PF-11 proposal (§4.1/§4.3/§4.4), the P0 threshold review
packet, the reproducible-baseline and validation-matrix docs, and any present
current worktree/config docs. It reports blockers preventing P4 old-path
deletion or default switching and four-role sign-off.

This is a read-only governance aid:
  - never modifies repository files, docs, manifests, defaults, or workflows;
  - never fabricates signatures, measurements, or PASS/external sign-off;
  - exits 0 only if every readiness criterion is evidenced as satisfied as
    far as the documents can show (expected NOT to happen on the current tree);
  - otherwise prints a clear blocker list and exits nonzero.

Usage:
  python3 .github/scripts/p0_p4_readiness.py
  python3 .github/scripts/p0_p4_readiness.py --repo-root PATH
  python3 .github/scripts/p0_p4_readiness.py --dry-run
  python3 .github/scripts/p0_p4_readiness.py --self-test
"""

from __future__ import annotations

import argparse
import re
import sys
import tempfile
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

PROPOSAL_DOC = "docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md"
PACKET_DOC = "docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md"
FINAL_APPROVAL_DOC = "docs/performance/design_reviews/p0_threshold_final_approval_2027-01-01.md"
BASELINE_DOC = "docs/performance/design_reviews/p0_reproducible_baseline_2027-01-01.md"
MATRIX_DOC = "docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md"

# Current worktree/config docs are read when present; they are not required
# for a minimal synthetic repository used by --self-test.
OPTIONAL_CONFIG_DOCS = (
    "docs/performance/design_reviews/defaultization_review_2026-12-31.md",
    "docs/performance/prf2_defaultization_decision_2026-12-31.md",
    "docs/performance/design_reviews/external_validation_review_2026-12-31.md",
)

REQUIRED_ROLES = ("设计负责人", "实现负责人", "评审负责人", "发布负责人")
REQUIRED_THRESHOLD_IDS = tuple(f"T-{i:02d}" for i in range(1, 10))

DRAFT_MARKERS = ("DRAFT", "草稿", "未批准", "未签核")
TBD_MARKERS = ("TBD", "待评审", "非实测", "待填", "空白")

NEGATIVE_STATUS_MARKERS = (
    "NOT EXECUTED",
    "未完成",
    "未满足",
    "未执行",
    "未关闭",
    "未签署",
    "未归档",
    "尚未",
    "仍缺",
    "仍待",
)

HARD_GATE_COMMANDS = (
    "go build ./...",
    "go vet ./...",
    "go test -count=1 ./...",
    "go test -race -shuffle=on ./...",
    "go test -tags ws_faultinject -race ./...",
    "go run scripts/releasecheck/main.go",
    "go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json",
    "python3 .github/scripts/run_perf_gate.py",
)

# Default-switch isolation: docs must still describe legacy/sync/opt-in
# defaults, and must not claim a PF-03/PF-11 default flip.
DEFAULT_ISOLATION_RE = re.compile(
    r"默认(?:值)?[^\n]{0,40}(?:仍|保持|一律保持|继续)[^\n]{0,40}"
    r"(?:legacy|旧实现|旧默认|旧路径|同步|opt-in|关闭)"
)
PF_DEFAULT_SWITCH_TERMS = (
    "single_writer",
    "unified_gate",
    "AuthGateMode",
    "WriteEngineMode",
    "ClientsRegistryMode",
    "CloseOwnerIndexMode",
    "ReconnectSupervisorMode",
    "writer_pool_enabled",
    "统一写引擎",
    "单写引擎",
)
DEFAULT_FLIP_VERB_RE = re.compile(r"(?:默认(?:已)?(?:切换|翻转|启用|改为|改成|变为)|已默认启用|defaults?\s+(?:switched|flipped|enabled))")
DEFAULT_FLIP_NEGATIONS = ("未", "不得", "不构成", "非", "禁止", "没有", "保持", "opt-in", "not ", "no ")

LOCAL_ONLY_RE = re.compile(
    r"仅为本机|仅本地|本地补充|单次本机|local[- ]only|仅为本机\s*loopback|本地.*冒烟"
)

EXTERNAL_POSITIVE_RE = re.compile(
    r"(?:外部签核|external\s+sign-?off)[^\n]{0,60}(?:已执行|已完成|已签署|EXECUTED)"
)
EXTERNAL_NEGATIVE_MARKERS = ("NOT EXECUTED", "未完成", "未执行", "未签署", "仍未", "非外部签核", "不构成外部签核")

GRAY_WINDOW_EVIDENCE_RE = re.compile(
    r"灰度窗口[^\n]{0,60}(?:已满足|已完成|已达成|确认满足)"
)
REAL_EVIDENCE_RE = re.compile(
    r"(?:完整基线|真实基线|硬门禁证据|门禁证据|原始证据)[^\n]{0,60}(?:已归档|归档完成|已完成|已执行|实测完成)"
)


def read_text(path: Path) -> Optional[str]:
    try:
        if not path.is_file():
            return None
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


def strip_fenced_code(text: str) -> str:
    return re.sub(r"(?ms)^[ \t]*(```+|~~~+)[^\n]*\n.*?^[ \t]*\1[ \t]*$", "", text)


def extract_section(text: str, heading_re: str) -> Optional[str]:
    match = re.search(heading_re, text, flags=re.MULTILINE)
    if not match:
        return None
    start = match.start()
    next_match = re.search(r"\n(?:##|###) ", text[match.end():])
    end = match.end() + next_match.start() if next_match else len(text)
    return text[start:end]


def split_table_row(line: str) -> Optional[List[str]]:
    stripped = line.strip()
    if not stripped.startswith("|"):
        return None
    inner = stripped.strip("|")
    return [cell.strip() for cell in inner.split("|")]


def table_rows(text: str) -> List[List[str]]:
    rows: List[List[str]] = []
    for line in strip_fenced_code(text).splitlines():
        if line.lstrip().startswith("|"):
            cells = split_table_row(line)
            if cells:
                rows.append(cells)
    return rows


def first_line_with(text: str, needle: str) -> Optional[str]:
    for line in text.splitlines():
        if needle in line:
            return line
    return None


def is_placeholder(cell: str) -> bool:
    value = cell.strip()
    if not value:
        return True
    return any(marker in value for marker in ("待填", "空白", "TBD", "待评审"))


def has_final_threshold_approval(root: Path) -> bool:
    """Return true only for the explicit owner-approved threshold record.

    A final approval record supersedes the historical DRAFT packet for B01/B10/B11
    threshold blocking checks, but never suppresses evidence/P4/external blockers.
    """
    text = read_text(root / FINAL_APPROVAL_DOC)
    if text is None:
        return False
    required = (
        "FINAL THRESHOLD APPROVAL",
        "负责人（用户本人）",
        "2027-01-01",
        "T-01",
        "T-09",
    )
    if not all(marker in text for marker in required):
        return False
    return all(tid in text for tid in REQUIRED_THRESHOLD_IDS)


def check_threshold_packet(packet_text: Optional[str], blockers: List[str], final_approved: bool = False) -> None:
    if packet_text is None:
        blockers.append(f"missing threshold review packet: {PACKET_DOC}")
        return

    found_draft = [marker for marker in DRAFT_MARKERS if marker in packet_text]
    if found_draft and not final_approved:
        blockers.append(
            "threshold packet remains DRAFT/unsigned: "
            + ", ".join(found_draft)
        )

    rows = table_rows(packet_text)
    for role in REQUIRED_ROLES:
        matches = [cells for cells in rows if cells and cells[0] == role]
        if not matches:
            blockers.append(f"threshold packet missing role row: {role}")
        else:
            row = matches[0]
            if len(row) < 6:
                blockers.append(f"threshold packet role row {role} has insufficient columns")
            elif any(is_placeholder(cell) for cell in row[3:6]):
                blockers.append(
                    f"threshold packet role signature/decision/date incomplete: {role}"
                )

    # §7.2 review record signature rows must be filled as well.
    for role in REQUIRED_ROLES:
        pattern = re.compile(
            r"^\s*\|\s*" + re.escape(role) + r"签字/日期\s*\|\s*([^|\n]*)\|",
            flags=re.MULTILINE,
        )
        match = pattern.search(packet_text)
        if not match:
            blockers.append(f"threshold packet missing §7.2 signature row: {role}")
        elif is_placeholder(match.group(1)):
            blockers.append(f"threshold packet §7.2 signature blank: {role}")


def check_thresholds(packet_text: Optional[str], proposal_text: Optional[str], blockers: List[str], final_approved: bool = False) -> None:
    if proposal_text is None:
        blockers.append(f"missing proposal document: {PROPOSAL_DOC}")
        return

    if final_approved:
        # Threshold values are owner-approved in the final approval record;
        # historical DRAFT/TBD wording remains as trace but does not block B01/B10/B11.
        return

    section_41 = extract_section(proposal_text, r"^### 4\.1\b")
    if section_41 is None:
        blockers.append("proposal §4.1 thresholds section missing")
    else:
        found = [marker for marker in TBD_MARKERS if marker in section_41]
        if found:
            blockers.append(
                "proposal §4.1 thresholds remain TBD/pending review: "
                + ", ".join(found)
            )

    if packet_text is not None:
        found = [marker for marker in TBD_MARKERS if marker in packet_text]
        if found:
            blockers.append(
                "threshold packet thresholds/fields remain TBD or blank: "
                + ", ".join(found)
            )


def check_p4_criteria(
    proposal_text: Optional[str],
    packet_text: Optional[str],
    matrix_text: Optional[str],
    combined_core: str,
    blockers: List[str],
) -> None:
    if proposal_text is not None:
        section_43 = extract_section(proposal_text, r"^### 4\.3\b")
        if section_43 is None:
            blockers.append("proposal §4.3 deletion criteria section missing")

    if packet_text is not None:
        rows = table_rows(packet_text)
        g8 = [cells for cells in rows if cells and cells[0] == "G-8"]
        if not g8:
            blockers.append("threshold packet missing G-8 P4 deletion-criteria row")
        else:
            row_text = " | ".join(g8[0])
            if any(marker in row_text for marker in NEGATIVE_STATUS_MARKERS):
                blockers.append("P4 §4.3 deletion criteria not evidenced: packet G-8 still negative/not met")
            elif "满足" not in row_text:
                blockers.append("P4 §4.3 deletion criteria not evidenced: packet G-8 has no satisfied status")

    found_negative = [marker for marker in NEGATIVE_STATUS_MARKERS if marker in combined_core]
    if found_negative:
        blockers.append(
            "P4 §4.3 criteria not evidenced (docs contain status markers): "
            + ", ".join(found_negative)
        )

    if not GRAY_WINDOW_EVIDENCE_RE.search(combined_core):
        blockers.append("P4 §4.3 gray-window stabilization evidence missing (no >=14-day/two-window evidence)")

    if not REAL_EVIDENCE_RE.search(combined_core):
        blockers.append("P4 §4.3 real final-code gate evidence/archival missing")

    if matrix_text is not None and "原始日志未归档" in matrix_text:
        blockers.append("validation matrix states raw execution logs are not archived")


def check_external_signoff(
    baseline_text: Optional[str],
    combined_core: str,
    blockers: List[str],
) -> None:
    found_negative = [marker for marker in EXTERNAL_NEGATIVE_MARKERS if marker in combined_core]
    if found_negative:
        blockers.append(
            "external sign-off not executed/evidenced: "
            + ", ".join(found_negative)
        )

    positive = False
    for line in combined_core.splitlines():
        if not re.search(r"外部签核|external\s+sign-?off", line, flags=re.IGNORECASE):
            continue
        if EXTERNAL_POSITIVE_RE.search(line) and not any(
            neg in line for neg in ("未", "非", "不", "NOT", "not ")
        ):
            positive = True
            break
    if not positive:
        blockers.append("external sign-off not executed/evidenced (no positive external sign-off record)")

    if baseline_text is None:
        blockers.append(f"missing reproducible baseline doc: {BASELINE_DOC}")
    else:
        if LOCAL_ONLY_RE.search(baseline_text):
            blockers.append("baseline evidence is local-only/smoke summary, not full archived P0 baseline")
        if "没有**有效的同机实测基线数值" in baseline_text or "没有有效的同机实测基线数值" in baseline_text:
            blockers.append("baseline doc states no valid same-machine measured baseline exists")


def check_default_isolation(all_text: str, blockers: List[str]) -> None:
    if not DEFAULT_ISOLATION_RE.search(all_text):
        blockers.append(
            "default switch isolation not documented (missing legacy/sync/opt-in default statement)"
        )

    for line in all_text.splitlines():
        if not DEFAULT_FLIP_VERB_RE.search(line):
            continue
        if not any(term in line for term in PF_DEFAULT_SWITCH_TERMS):
            continue
        if any(neg in line for neg in DEFAULT_FLIP_NEGATIONS):
            continue
        blockers.append(
            "default flip evidence present while defaults must stay legacy/sync/opt-in: "
            + line.strip()[:140]
        )


def check_hard_gate_evidence(
    baseline_text: Optional[str],
    combined_core: str,
    blockers: List[str],
) -> None:
    if baseline_text is None:
        # Missing baseline already reported by external-signoff check.
        return

    for command in HARD_GATE_COMMANDS:
        if command not in baseline_text:
            blockers.append(f"hard gate evidence command not pinned in baseline doc: {command}")

    if not REAL_EVIDENCE_RE.search(combined_core):
        blockers.append("hard gate evidence not archived (no archived full gate evidence statement)")

    for marker in ("仍缺", "尚未", "无新实测基线数值", "仍待"):
        if marker in baseline_text:
            blockers.append(f"hard gate evidence incomplete in baseline doc: {marker}")
            break


def collect_docs(root: Path) -> Tuple[Dict[str, Optional[str]], str]:
    texts: Dict[str, Optional[str]] = {
        PROPOSAL_DOC: read_text(root / PROPOSAL_DOC),
        PACKET_DOC: read_text(root / PACKET_DOC),
        BASELINE_DOC: read_text(root / BASELINE_DOC),
        MATRIX_DOC: read_text(root / MATRIX_DOC),
    }
    extra_chunks: List[str] = []
    for rel in OPTIONAL_CONFIG_DOCS:
        text = read_text(root / rel)
        if text is not None:
            texts[rel] = text
            extra_chunks.append(text)

    core_chunks = [text for text in texts.values() if text is not None]
    all_text = "\n".join(core_chunks + extra_chunks)
    return texts, all_text


def check_repo(root: Path) -> List[str]:
    blockers: List[str] = []
    texts, all_text = collect_docs(root)
    proposal_text = texts.get(PROPOSAL_DOC)
    packet_text = texts.get(PACKET_DOC)
    baseline_text = texts.get(BASELINE_DOC)
    matrix_text = texts.get(MATRIX_DOC)

    if baseline_text is None:
        blockers.append(f"missing reproducible baseline doc: {BASELINE_DOC}")
    if matrix_text is None:
        blockers.append(f"missing validation matrix doc: {MATRIX_DOC}")

    core_chunks = [text for text in (proposal_text, packet_text, baseline_text, matrix_text) if text is not None]
    combined_core = "\n".join(core_chunks)

    final_approved = has_final_threshold_approval(root)
    check_threshold_packet(packet_text, blockers, final_approved)
    check_thresholds(packet_text, proposal_text, blockers, final_approved)
    check_p4_criteria(proposal_text, packet_text, matrix_text, combined_core, blockers)
    check_external_signoff(baseline_text, combined_core, blockers)
    check_default_isolation(all_text, blockers)
    check_hard_gate_evidence(baseline_text, combined_core, blockers)

    # Preserve order while deduplicating identical blocker strings.
    seen = set()
    unique: List[str] = []
    for blocker in blockers:
        if blocker not in seen:
            seen.add(blocker)
            unique.append(blocker)
    return unique


def report(root: Path) -> Tuple[bool, List[str]]:
    blockers = check_repo(root)
    if blockers:
        for idx, blocker in enumerate(blockers, start=1):
            print(f"  {idx}. {blocker}")
        print(f"P4-READINESS BLOCKED: {len(blockers)} blocker(s)")
        return False, blockers
    print("P4-READINESS READY")
    return True, []


def _ready_docs() -> Dict[str, str]:
    commands = "\n".join(f"- `{cmd}`" for cmd in HARD_GATE_COMMANDS)
    proposal = (
        "# PF-03 / PF-11 proposal\n\n"
        "默认仍 legacy/同步/opt-in 默认，未切换默认、未删除旧路径。\n\n"
        "### 4.1 性能与安全验收阈值\n\n"
        "T-01 p50 回归 <= +5%，p99 回归 <= +10%，四角色确认完成。\n"
        "T-09 安全/正确性硬门禁全部通过。\n\n"
        "### 4.2 每阶段内部开关\n\n"
        "P1-P3 开关 opt-in，默认 legacy。\n\n"
        "### 4.3 旧路径删除判据与责任角色\n\n"
        "灰度窗口已满足（>= 2 发布窗口且 >= 14 天）。\n"
        "完整基线已归档。\n"
        "四角色已确认删除清单与回退点。\n\n"
        "### 4.4 决策项\n\n"
        "D1-D6 已关闭，不改变默认。\n"
    )
    role_rows = "\n".join(
        f"| {role} | duty | point | 已签署 | 同意 | 2027-02-01 |" for role in REQUIRED_ROLES
    )
    sig_rows = "\n".join(
        f"| {role}签字/日期 | 已签署 2027-02-01 |" for role in REQUIRED_ROLES
    )
    packet = (
        "# P0 threshold packet\n\n"
        "状态：评审完成，四角色已签署；阈值已确认。\n\n"
        "| 编号 | 门禁项 | 基线 | 目标值 | SLO关系 | 方法 | 证据 | 设计确认 | 实现确认 | 评审确认 | 发布确认 | 最终决定 |\n"
        "|---|---|---|---|---|---|---|---|---|---|---|---|\n"
        "| T-01 | latency | old | +5% | none | benchstat | archived | yes | yes | yes | yes | approved |\n\n"
        "| 角色 | 职责 | 关键点 | 签字 | 决定 | 日期 |\n"
        "|---|---|---|---|---|---|\n"
        f"{role_rows}\n\n"
        "| # | 检查项 | 判定标准 | 当前事实 | 状态 | 证据引用 |\n"
        "|---|---|---|---|---|---|\n"
        "| G-8 | P4 旧路径删除判据 | §4.3 | 灰度窗口/实跑证据/四角色确认已满足 | 已满足 | archived |\n\n"
        "| 字段 | 内容 |\n|---|---|\n"
        f"{sig_rows}\n"
    )
    baseline = (
        "# P0 reproducible baseline\n\n"
        "## 1. 固定输入\n\n"
        "默认仍 legacy/旧行为，opt-in 开关未改默认。\n\n"
        "## 2. 固定命令清单\n\n"
        f"{commands}\n\n"
        "完整基线已归档，硬门禁证据已归档（manifest.sha256 / archive.json）。\n"
        "外部签核已执行并记录。\n"
    )
    matrix = (
        "# P0 validation matrix\n\n"
        "默认仍 legacy/同步/opt-in 默认。\n"
        "完整基线已归档，外部签核已执行。\n"
    )
    return {
        PROPOSAL_DOC: proposal,
        PACKET_DOC: packet,
        BASELINE_DOC: baseline,
        MATRIX_DOC: matrix,
    }


def self_test() -> None:
    with tempfile.TemporaryDirectory(prefix="p4-readiness-", dir="/tmp") as tmp:
        root = Path(tmp)
        ready = _ready_docs()
        for rel, content in ready.items():
            path = root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")

        ok, blockers = report(root)
        assert ok and blockers == [], blockers

        def expect_blocker(rel: str, new_content: str, needle: str) -> None:
            original = (root / rel).read_text(encoding="utf-8")
            (root / rel).write_text(new_content, encoding="utf-8")
            blockers = check_repo(root)
            assert any(needle in b for b in blockers), (needle, blockers)
            (root / rel).write_text(original, encoding="utf-8")

        # Draft packet / blank signature.
        expect_blocker(
            PACKET_DOC,
            ready[PACKET_DOC] + "\n状态：DRAFT 未批准 未签核\n",
            "remains DRAFT/unsigned",
        )
        expect_blocker(
            PACKET_DOC,
            ready[PACKET_DOC].replace("| 设计负责人 | duty | point | 已签署 | 同意 | 2027-02-01 |",
                                      "| 设计负责人 | duty | point |  |  |  |"),
            "role signature/decision/date incomplete",
        )

        # TBD thresholds in proposal/packet.
        expect_blocker(
            PROPOSAL_DOC,
            ready[PROPOSAL_DOC].replace("T-01 p50 回归 <= +5%", "T-01 p50 回归 TBD 待评审"),
            "proposal §4.1 thresholds remain TBD",
        )
        expect_blocker(
            PACKET_DOC,
            ready[PACKET_DOC] + "\n目标值 proposed/TBD 待评审\n",
            "threshold packet thresholds/fields remain TBD",
        )

        # P4 criteria not evidenced, negative markers, G-8 not met.
        expect_blocker(
            PACKET_DOC,
            ready[PACKET_DOC].replace("已满足 | archived", "未满足 | NOT EXECUTED"),
            "G-8 still negative",
        )
        expect_blocker(
            BASELINE_DOC,
            ready[BASELINE_DOC] + "\nNOT EXECUTED 未完成\n",
            "P4 §4.3 criteria not evidenced",
        )

        # External sign-off missing/negative and local-only baseline.
        expect_blocker(
            BASELINE_DOC,
            ready[BASELINE_DOC].replace("外部签核已执行并记录。", "外部签核 NOT EXECUTED 未完成。"),
            "external sign-off not executed",
        )
        expect_blocker(
            BASELINE_DOC,
            ready[BASELINE_DOC].replace("完整基线已归档", "仅为本机单次本机冒烟，尚未完整实测"),
            "local-only",
        )

        # Default isolation broken (positive default flip claim).
        expect_blocker(
            PROPOSAL_DOC,
            ready[PROPOSAL_DOC] + "\n默认已切换为 single_writer 默认启用。\n",
            "default flip evidence present",
        )
        originals = {rel: (root / rel).read_text(encoding="utf-8") for rel in ready}
        (root / PROPOSAL_DOC).write_text(
            ready[PROPOSAL_DOC].replace(
                "默认仍 legacy/同步/opt-in 默认，未切换默认、未删除旧路径。",
                "全部开关仅描述。",
            ),
            encoding="utf-8",
        )
        (root / BASELINE_DOC).write_text(
            ready[BASELINE_DOC].replace(
                "默认仍 legacy/旧行为，opt-in 开关未改默认。",
                "行为说明。",
            ),
            encoding="utf-8",
        )
        (root / MATRIX_DOC).write_text(
            ready[MATRIX_DOC].replace(
                "默认仍 legacy/同步/opt-in 默认。",
                "行为说明。",
            ),
            encoding="utf-8",
        )
        default_blockers = check_repo(root)
        assert any("default switch isolation not documented" in b for b in default_blockers), default_blockers
        for rel, content in originals.items():
            (root / rel).write_text(content, encoding="utf-8")

        # Missing hard gate command / unarchived evidence.
        expect_blocker(
            BASELINE_DOC,
            ready[BASELINE_DOC].replace("- `go test -race -shuffle=on ./...`\n", ""),
            "hard gate evidence command not pinned",
        )
        expect_blocker(
            BASELINE_DOC,
            ready[BASELINE_DOC].replace("完整基线已归档，硬门禁证据已归档（manifest.sha256 / archive.json）。", "仍待完整实测。"),
            "hard gate evidence",
        )

    print("P4-READINESS SELF-TEST OK")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Check P4 deletion/default-switch readiness")
    parser.add_argument("--repo-root", default="", help="repository root (default: script parent repo)")
    parser.add_argument("--self-test", action="store_true", help="run built-in ready/not-ready self test")
    parser.add_argument("--dry-run", action="store_true", help="print report only (never writes files)")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parents[2]
    ok, _ = report(root)
    # --dry-run is read-only by design; same report and exit semantics.
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
