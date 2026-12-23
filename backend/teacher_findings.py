"""What the teachers' sheets say about each case (backend/SCORING_RULE.md, 1-3).

A *finding* is a set: the system labels a teacher's answer translates to, plus
the markers below for answers that are not a cause. The teachers' list has no
label for an extra join or a boundary slip, so their notes are coded by hand
first. This command writes the notes out for coding, without the query, the
family or any system answer beside them:

    python -m backend.teacher_findings --rater1 S1.csv --rater2 S2.csv \
        [--rater3 S3.csv] --out CAUSES.csv
"""

import argparse
import csv
import os
from types import MappingProxyType
from typing import Any, Dict, FrozenSet, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from backend.hypothesis import DETERMINISTIC_TO_LABEL

RATER_VOCABULARY = frozenset({
    "MISSING_WHERE", "WRONG_JOIN_TYPE", "CARTESIAN_PRODUCT", "MISSING_GROUP_BY",
    "HAVING_vs_WHERE", "WRONG_SET_OP", "IN_FOR_DIVISION", "NOT_IN_vs_NOT_EXISTS",
    "MISSING_CORRELATED_REF", "IN_vs_EXISTS", "NULL_EQUALITY",
    "CORRECT_ALTERNATIVE", "WRONG_UNDIAGNOSED", "AMBIGUOUS", "OTHER",
})
LABEL_SEPARATOR = ";"

NOT_WRONG = "NOT_WRONG"                 # the submission is correct
AMBIGUOUS = "AMBIGUOUS"                 # the task allows more than one reading
REFERENCE_FAULT = "REFERENCE_FAULT"     # the reference does not answer the task
OTHER_CAUSE = "OTHER_CAUSE"             # a stated cause the system has no name for
NO_LISTED_CAUSE = "NO_LISTED_CAUSE"     # WRONG_UNDIAGNOSED, and no cause in the note
UNSTATED = "UNSTATED"                   # wrong for a reason nobody, or only one, stated

NO_CODE = "NONE"
CAUSE_CODES: Mapping[str, Optional[str]] = MappingProxyType({
    "EXTRA_JOIN": "Other-Extraneous-Join",
    "BOUNDARY": "Other-Predicate-Boundary",
    "OTHER_CAUSE": OTHER_CAUSE,
    "REFERENCE_FAULT": REFERENCE_FAULT,
    NO_CODE: None,
})
UNLISTED_CAUSES = frozenset({"Other-Extraneous-Join", "Other-Predicate-Boundary", OTHER_CAUSE})
NO_CAUSE_GIVEN = frozenset({UNSTATED, NO_LISTED_CAUSE})
# What a label means when its note adds nothing.
_PLAIN_MARKERS: Mapping[str, str] = MappingProxyType({
    "CORRECT_ALTERNATIVE": NOT_WRONG, "AMBIGUOUS": AMBIGUOUS,
    "OTHER": UNSTATED, "WRONG_UNDIAGNOSED": NO_LISTED_CAUSE,
})
NOTES_FIELDS = ("rater", "item_id", "label", "note", "cause")

Finding = FrozenSet[str]
Causes = Mapping[Tuple[int, str], str]


class ScoreError(ValueError):
    """The inputs cannot be scored as given."""


class Answer(NamedTuple):
    labels: Tuple[str, ...]
    note: str


def _rows(path: str, required: Sequence[str]) -> List[Dict[str, str]]:
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        missing = [name for name in required if name not in (reader.fieldnames or [])]
    if missing:
        raise ScoreError("%s has no column %s" % (path, ", ".join(missing)))
    return rows


# ── reading ──────────────────────────────────────────────────────────────────

def _parse_labels(item: str, cell: str) -> Tuple[str, ...]:
    labels = tuple(part.strip() for part in cell.split(LABEL_SEPARATOR) if part.strip())
    unknown = [label for label in labels if label not in RATER_VOCABULARY]
    if unknown:
        raise ScoreError("%s: %s not in the rater vocabulary" % (item, ", ".join(unknown)))
    return labels


def read_sheet(path: str) -> Dict[str, Answer]:
    """item_id -> answer. Rows with no label are left out."""
    sheet: Dict[str, Answer] = {}
    for row in _rows(path, ("item_id", "label", "notes")):
        item = row["item_id"].strip()
        labels = _parse_labels(item, row["label"] or "")
        if not labels:
            continue
        if item in sheet:
            raise ScoreError("%s: %s appears twice" % (path, item))
        sheet[item] = Answer(labels, (row["notes"] or "").strip())
    return sheet


def to_run_ids(findings: Mapping[str, Finding], key_path: str) -> Dict[str, Finding]:
    """A series sheet's findings, under the item ids the probe run uses."""
    run_ids = {row["item_id"]: row["run_item_id"]
               for row in _rows(key_path, ("item_id", "run_item_id"))}
    unknown = sorted(set(findings) - set(run_ids))
    if unknown:
        raise ScoreError("not in the key: %s" % ", ".join(unknown))
    return {run_ids[item]: finding for item, finding in findings.items()}


# ── coding the notes ─────────────────────────────────────────────────────────

def write_notes_file(sheets: Mapping[int, Mapping[str, Answer]], path: str) -> int:
    """Every note, with an empty `cause` column. Returns how many there are."""
    if os.path.exists(path):
        raise ScoreError("%s already exists; it may hold coding" % path)
    notes = [(rater, item, LABEL_SEPARATOR.join(answer.labels), answer.note, "")
             for rater, sheet in sorted(sheets.items())
             for item, answer in sorted(sheet.items()) if answer.note]
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(NOTES_FIELDS)
        writer.writerows(notes)
    return len(notes)


def read_causes(path: str) -> Dict[Tuple[int, str], str]:
    """(teacher, item_id) -> code. Uncoded rows are left out."""
    causes = {}
    for row in _rows(path, ("rater", "item_id", "cause")):
        code = (row["cause"] or "").strip()
        if not code:
            continue
        if code not in CAUSE_CODES:
            raise ScoreError("%s: %s is not a cause code" % (row["item_id"], code))
        causes[(int(row["rater"]), row["item_id"].strip())] = code
    return causes


def _finding(answer: Answer, code: str) -> Finding:
    stated = CAUSE_CODES[code]
    if stated == REFERENCE_FAULT:
        return frozenset({REFERENCE_FAULT})
    found = {DETERMINISTIC_TO_LABEL.get(label) or _PLAIN_MARKERS[label]
             for label in answer.labels}
    # A stated cause replaces "no cause given" and adds to anything else.
    return frozenset((found - NO_CAUSE_GIVEN) | {stated}) if stated else frozenset(found)


def code_findings(rater: int, sheet: Mapping[str, Answer], causes: Causes) -> Dict[str, Finding]:
    """One teacher's findings. Every note needs a code, and every code a note."""
    uncoded = [item for item, answer in sorted(sheet.items())
               if answer.note and (rater, item) not in causes]
    if uncoded:
        raise ScoreError("teacher %d: notes not coded yet: %s" % (rater, ", ".join(uncoded)))
    groundless = sorted(item for teacher, item in causes
                        if teacher == rater and not (item in sheet and sheet[item].note))
    if groundless:
        raise ScoreError("teacher %d: coded without a note: %s" % (rater, ", ".join(groundless)))
    return {item: _finding(answer, causes.get((rater, item), NO_CODE))
            for item, answer in sheet.items()}


# ── settling ─────────────────────────────────────────────────────────────────

def _both_say_unlisted(one: Finding, two: Finding) -> bool:
    """Both: wrong, not on the list. At least one of them gives no cause."""
    unlisted = UNLISTED_CAUSES | NO_CAUSE_GIVEN
    return one | two <= unlisted and bool((one | two) & NO_CAUSE_GIVEN)


def _settle_one(one: Finding, two: Finding, third: Optional[Finding]) -> Optional[Finding]:
    if one & two:
        return one & two
    if third:
        return third
    return frozenset({UNSTATED}) if _both_say_unlisted(one, two) else None


def settle(one: Mapping[str, Finding], two: Mapping[str, Finding],
           third: Optional[Mapping[str, Finding]] = None) -> Tuple[Dict[str, Finding], List[str]]:
    """Settled findings, and the items only a third teacher could settle."""
    third = third or {}
    results = {item: _settle_one(one[item], two[item], third.get(item))
               for item in sorted(set(one) & set(two))}
    return ({item: finding for item, finding in results.items() if finding},
            [item for item, finding in results.items() if not finding])


# ── command line ─────────────────────────────────────────────────────────────

def add_sheet_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--rater1", required=True)
    parser.add_argument("--rater2", required=True)
    parser.add_argument("--rater3", help="the third teacher's answers to disputed items")


def read_sheets(args: Any) -> Dict[int, Dict[str, Answer]]:
    paths = {1: args.rater1, 2: args.rater2, 3: args.rater3}
    return {rater: read_sheet(path) for rater, path in paths.items() if path}


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Write the teachers' notes out for coding.")
    add_sheet_arguments(parser)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    count = write_notes_file(read_sheets(args), args.out)
    print("%d notes written to %s\nfill `cause` with one of: %s"
          % (count, args.out, ", ".join(CAUSE_CODES)))


if __name__ == "__main__":
    main()
