"""Score a probe run against the teachers' labels (draft Sec. 9, Table tab:feasibility).

The rule was fixed before any label was opened: backend/SCORING_RULE.md. This
module applies its sections 4 and 5. Sections 1 to 3, which turn the teachers'
sheets into one settled finding per case, are in backend/teacher_findings.py.

Every scored case lands in exactly one column:

- correct:      the released diagnosis is the teachers' finding;
- false_label:  it is not, or the submission did not need correcting;
- unconfirmed:  the teachers gave no cause, and their list lacks the released one;
- fix_only:     a checked repair was released without a diagnosis;
- no_answer:    rejection, or any kind of abstention.

    python -m backend.probe_score RUN --rater1 S1.csv --rater2 S2.csv \
        [--rater3 S3.csv] [--causes CAUSES.csv] [--key KEY.csv]

`--causes` is needed as soon as a sheet has a note; `--key` translates the ids
of a further set of sheets (`make-sheets --series`).
"""

import argparse
import json
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from backend.acceptance import DOWNGRADED_LABEL
from backend.hypothesis import LABELS, is_residual_label
from backend.teacher_findings import (
    AMBIGUOUS, NO_CAUSE_GIVEN, NO_LISTED_CAUSE, NOT_WRONG, OTHER_CAUSE, REFERENCE_FAULT,
    UNLISTED_CAUSES, Finding, ScoreError, add_sheet_arguments, code_findings, read_causes,
    read_sheets, settle, to_run_ids,
)

UNFINISHED = frozenset({"error"})
NOTHING_TO_CORRECT = frozenset({NOT_WRONG, AMBIGUOUS})
GOOD_ABSTENTION = frozenset({AMBIGUOUS, NO_LISTED_CAUSE})
NAMEABLE = frozenset(LABELS) | (UNLISTED_CAUSES - {OTHER_CAUSE})
VERDICTS = ("correct", "false_label", "unconfirmed", "fix_only", "no_answer")
COUNTS = ("n",) + VERDICTS + ("nameable", "good_abstentions")


def _released(record: Mapping[str, Any]) -> List[str]:
    return list(record.get("released_labels") or []) if record.get("outcome") == "ACCEPT" else []


def _verdict(released: Sequence[str], finding: Finding) -> str:
    """The column one case lands in (SCORING_RULE.md, section 4)."""
    if not released:
        return "no_answer"
    if finding & NOTHING_TO_CORRECT:
        return "false_label"
    named = set(released) - {DOWNGRADED_LABEL}
    if not named:
        return "fix_only"
    if named <= finding:
        return "correct"
    if finding & NO_CAUSE_GIVEN and all(is_residual_label(label) for label in named):
        return "unconfirmed"
    return "false_label"


def _tally(row: Mapping[str, int], verdict: str, finding: Finding) -> Dict[str, int]:
    has_cause = bool(finding & NAMEABLE) and not finding & NOTHING_TO_CORRECT
    good = verdict == "no_answer" and bool(finding & GOOD_ABSTENTION)
    return {**row, "n": row["n"] + 1, verdict: row[verdict] + 1,
            "nameable": row["nameable"] + has_cause,
            "good_abstentions": row["good_abstentions"] + good}


def _ratio(numerator: int, denominator: int) -> Optional[float]:
    return numerator / denominator if denominator else None


def _with_rates(row: Mapping[str, int]) -> Dict[str, Any]:
    judged = row["correct"] + row["false_label"]
    doubtful = row["false_label"] + row["unconfirmed"]
    return {**row,
            "recall": _ratio(row["correct"], row["nameable"]),
            "false_label_rate": _ratio(row["false_label"], judged),
            "false_label_rate_worst": _ratio(doubtful, judged + row["unconfirmed"]),
            "fix_only_rate": _ratio(row["fix_only"], row["n"]),
            "abstain_rate": _ratio(row["no_answer"], row["n"]),
            "abstention_precision": _ratio(row["good_abstentions"], row["no_answer"])}


def score(records: Iterable[Mapping[str, Any]],
          findings: Mapping[str, Finding]) -> Dict[str, Any]:
    """Per-family rows and an 'all' row, with the cases left out counted."""
    rows: Dict[str, Dict[str, int]] = defaultdict(lambda: dict.fromkeys(COUNTS, 0))
    dropped = not_scored = 0
    for record in records:
        if record.get("status") in UNFINISHED:
            raise ScoreError("case %s ended in error; finish the run before scoring"
                             % record.get("case_id"))
        finding = findings.get(record.get("item_id") or "")
        if finding is None:
            not_scored += 1
            continue
        if REFERENCE_FAULT in finding:
            dropped += 1
            continue
        verdict = _verdict(_released(record), finding)
        for key in (record["family"], "all"):
            rows[key] = _tally(rows[key], verdict, finding)
    return {**{key: _with_rates(row) for key, row in sorted(rows.items())},
            "dropped": dropped, "not_scored": not_scored}


# ── command line ─────────────────────────────────────────────────────────────

def _cases(run_path: str) -> List[Dict[str, Any]]:
    from backend.probe import read_run
    _, latest = read_run(run_path)
    return list(latest.values())


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("run")
    add_sheet_arguments(parser)
    parser.add_argument("--causes", help="the coded notes (backend.teacher_findings)")
    parser.add_argument("--key", help="answer key of a series of sheets")
    args = parser.parse_args(argv)

    causes = read_causes(args.causes) if args.causes else {}
    coded = {rater: code_findings(rater, sheet, causes)
             for rater, sheet in read_sheets(args).items()}
    teachers = {rater: to_run_ids(found, args.key) if args.key else found
                for rater, found in coded.items()}
    settled, unresolved = settle(teachers[1], teachers[2], teachers.get(3))
    cases = _cases(args.run)
    print(json.dumps({"unresolved": unresolved,
                      "settled": score(cases, settled),
                      "teacher_1_alone": score(cases, teachers[1]),
                      "teacher_2_alone": score(cases, teachers[2])}, indent=2))


if __name__ == "__main__":
    main()
