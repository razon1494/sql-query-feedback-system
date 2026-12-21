"""Score a probe run against adjudicated labels (draft Sec. 9, Table tab:feasibility).

Per family, the draft asks for:

- recall recovered: accepted diagnoses matching the adjudicated label, over the
  cases whose adjudicated label names a misconception the system can name;
- false-label rate: acceptances whose label does not match, over acceptances;
- abstention rate: cases that release no label (rejection, verifier abstention,
  model abstention, refusal), over all cases;
- abstention precision: abstentions the panel marked WRONG_UNDIAGNOSED or
  AMBIGUOUS, over abstentions.

Raters label in their own vocabulary (adjudication/PROTOCOL.md), which maps to
system labels through DETERMINISTIC_TO_LABEL. Any label released on an item the
panel called CORRECT_ALTERNATIVE is a false label.

How an accepted `Other-*` label should count is not settled. By default such
acceptances are set aside and reported as `other_accepted`, neither right nor
wrong. `other_matches` names the rater labels (for example OTHER) that an
`Other-*` acceptance is to be scored against instead.

    python -m backend.probe_score RUN --rater1 S1.csv --rater2 S2.csv \
        [--resolution R.csv] [--key KEY.csv] [--other-matches OTHER]

A further set of sheets (`make-sheets --series`) has ids of its own; `--key`
is the answer key that translates them.
"""

import argparse
import csv
import json
from collections import Counter, defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from backend.hypothesis import DETERMINISTIC_TO_LABEL, is_residual_label

RATER_VOCABULARY = frozenset({
    "MISSING_WHERE", "WRONG_JOIN_TYPE", "CARTESIAN_PRODUCT", "MISSING_GROUP_BY",
    "HAVING_vs_WHERE", "WRONG_SET_OP", "IN_FOR_DIVISION", "NOT_IN_vs_NOT_EXISTS",
    "MISSING_CORRELATED_REF", "IN_vs_EXISTS", "NULL_EQUALITY",
    "CORRECT_ALTERNATIVE", "WRONG_UNDIAGNOSED", "AMBIGUOUS", "OTHER",
})
GOOD_ABSTENTION = frozenset({"WRONG_UNDIAGNOSED", "AMBIGUOUS"})
CORRECT_ALTERNATIVE = "CORRECT_ALTERNATIVE"
UNFINISHED = frozenset({"error"})
LABEL_SEPARATOR = ";"

Labels = Tuple[str, ...]


class ScoreError(ValueError):
    """The inputs cannot be scored as given."""


# ── sheets ───────────────────────────────────────────────────────────────────

def _parse_labels(item: str, cell: str) -> Labels:
    labels = tuple(part.strip() for part in cell.split(LABEL_SEPARATOR) if part.strip())
    unknown = [label for label in labels if label not in RATER_VOCABULARY]
    if unknown:
        raise ScoreError("%s: %s not in the rater vocabulary" % (item, ", ".join(unknown)))
    return labels


def read_sheet(path: str) -> Dict[str, Labels]:
    """item_id -> labels, primary first. Rows with no label are left out."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    if rows and ("item_id" not in rows[0] or "label" not in rows[0]):
        raise ScoreError("%s has no item_id and label columns" % path)
    sheet = {}
    for row in rows:
        labels = _parse_labels(row["item_id"], row.get("label") or "")
        if labels:
            sheet[row["item_id"].strip()] = labels
    return sheet


def to_run_ids(sheet: Mapping[str, Labels], key_path: str) -> Dict[str, Labels]:
    """A series sheet's labels, under the item ids the probe run uses."""
    with open(key_path, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    if not rows or not {"item_id", "run_item_id"} <= set(rows[0]):
        raise ScoreError("%s has no item_id and run_item_id columns" % key_path)
    run_ids = {row["item_id"]: row["run_item_id"] for row in rows}
    unknown = sorted(set(sheet) - set(run_ids))
    if unknown:
        raise ScoreError("not in the key: %s" % ", ".join(unknown))
    return {run_ids[item]: labels for item, labels in sheet.items()}


def resolve(one: Mapping[str, Labels], two: Mapping[str, Labels],
            resolution: Optional[Mapping[str, Labels]] = None) -> Tuple[Dict[str, Labels], List[str]]:
    """Adjudicated labels: agreed primary labels, else the third rater's.

    When the two primaries agree, the agreed label stands alone; secondary
    labels are not adjudicated, so they are not scored.
    """
    resolution = resolution or {}
    gold, unresolved = {}, []
    for item in sorted(set(one) & set(two)):
        if item in resolution:
            gold[item] = tuple(resolution[item])
        elif one[item][0] == two[item][0]:
            gold[item] = (one[item][0],)
        else:
            unresolved.append(item)
    return gold, unresolved


def agreement(one: Mapping[str, Labels], two: Mapping[str, Labels]) -> Dict[str, Any]:
    """Raw agreement and Cohen's kappa on the primary label, over shared items."""
    items = sorted(set(one) & set(two))
    n = len(items)
    if n == 0:
        return {"n": 0, "agree": 0, "kappa": None}
    a = [one[i][0] for i in items]
    b = [two[i][0] for i in items]
    agree = sum(x == y for x, y in zip(a, b))
    count_a, count_b = Counter(a), Counter(b)
    expected = sum(count_a[k] * count_b[k] for k in count_a) / (n * n)
    observed = agree / n
    kappa = None if expected == 1 else (observed - expected) / (1 - expected)
    return {"n": n, "agree": agree, "kappa": kappa}


# ── scoring ──────────────────────────────────────────────────────────────────

def _empty_row() -> Dict[str, Any]:
    return {"n": 0, "diagnosable": 0, "correct": 0, "false_label": 0,
            "other_accepted": 0, "abstained": 0, "good_abstentions": 0,
            "correct_alternative": 0}


def _judge(released: Sequence[str], gold: Labels, other_matches: frozenset) -> str:
    """'correct', 'false' or 'other' for one acceptance."""
    if CORRECT_ALTERNATIVE in gold:
        return "false"
    named = {label for label in released if not is_residual_label(label)}
    if named:
        mapped = {DETERMINISTIC_TO_LABEL[g] for g in gold if g in DETERMINISTIC_TO_LABEL}
        return "correct" if named <= mapped else "false"
    if not other_matches:
        return "other"
    return "correct" if other_matches & set(gold) else "false"


def _tally(row: Dict[str, Any], record: Mapping[str, Any], gold: Labels,
           other_matches: frozenset) -> None:
    row["n"] += 1
    mapped = [g for g in gold if g in DETERMINISTIC_TO_LABEL]
    row["diagnosable"] += bool(mapped or other_matches & set(gold))
    row["correct_alternative"] += CORRECT_ALTERNATIVE in gold
    released = record.get("released_labels") or [] if record.get("outcome") == "ACCEPT" else []
    if not released:
        row["abstained"] += 1
        row["good_abstentions"] += bool(GOOD_ABSTENTION & set(gold))
        return
    verdict = _judge(released, gold, other_matches)
    row[{"correct": "correct", "false": "false_label", "other": "other_accepted"}[verdict]] += 1


def _ratio(numerator: int, denominator: int) -> Optional[float]:
    return numerator / denominator if denominator else None


def _with_rates(row: Dict[str, Any]) -> Dict[str, Any]:
    accepted = row["correct"] + row["false_label"]
    return {**row,
            "recall": _ratio(row["correct"], row["diagnosable"]),
            "false_label_rate": _ratio(row["false_label"], accepted),
            "abstain_rate": _ratio(row["abstained"], row["n"]),
            "abstention_precision": _ratio(row["good_abstentions"], row["abstained"])}


def score(records: Iterable[Mapping[str, Any]], gold: Mapping[str, Labels],
          other_matches: Sequence[str] = ()) -> Dict[str, Any]:
    """Per-family rows and an 'all' row; `unlabelled` counts unscored cases."""
    others = frozenset(other_matches)
    rows: Dict[str, Dict[str, Any]] = defaultdict(_empty_row)
    unlabelled = 0
    for record in records:
        if record.get("status") in UNFINISHED:
            raise ScoreError("case %s ended in error; finish the run before scoring"
                             % record.get("case_id"))
        item = record.get("item_id")
        if not item or item not in gold:
            unlabelled += 1
            continue
        for key in (record["family"], "all"):
            _tally(rows[key], record, gold[item], others)
    result: Dict[str, Any] = {key: _with_rates(row) for key, row in sorted(rows.items())}
    result["unlabelled"] = unlabelled
    return result


# ── command line ─────────────────────────────────────────────────────────────

def _cases(run_path: str) -> List[Dict[str, Any]]:
    from backend.probe import read_run
    _, latest = read_run(run_path)
    return list(latest.values())


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("run")
    parser.add_argument("--rater1", required=True)
    parser.add_argument("--rater2", required=True)
    parser.add_argument("--resolution")
    parser.add_argument("--key", help="answer key of a series of sheets")
    parser.add_argument("--other-matches", default="",
                        help="comma-separated rater labels an Other-* acceptance matches")
    args = parser.parse_args(argv)

    def load(path: str) -> Dict[str, Labels]:
        sheet = read_sheet(path)
        return to_run_ids(sheet, args.key) if args.key else sheet

    one, two = load(args.rater1), load(args.rater2)
    resolution = load(args.resolution) if args.resolution else None
    gold, unresolved = resolve(one, two, resolution)
    others = [x.strip() for x in args.other_matches.split(",") if x.strip()]
    print(json.dumps({"agreement": agreement(one, two), "unresolved": unresolved,
                      "scores": score(_cases(args.run), gold, others)}, indent=2))


if __name__ == "__main__":
    main()
