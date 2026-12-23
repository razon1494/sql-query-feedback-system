"""Scoring the Sec. 9 probe (Table tab:feasibility) by backend/SCORING_RULE.md, 4-5."""

import csv
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend import probe_score                                     # noqa: E402
from backend.probe_score import score                               # noqa: E402
from backend.teacher_findings import (                              # noqa: E402
    AMBIGUOUS, NOT_WRONG, NO_LISTED_CAUSE, OTHER_CAUSE, REFERENCE_FAULT, UNSTATED,
    ScoreError,
)

EXTRA = "Other-Extraneous-Join"
BOUNDARY = "Other-Predicate-Boundary"
FIX_ONLY = "Other-Candidate-Cause"
CORRELATION = "CORRELATION_ERROR"
COUNTS = ("correct", "false_label", "unconfirmed", "fix_only", "no_answer")


def _rec(item, family, outcome=None, labels=(), status="decided"):
    return {"type": "case", "case_id": "c" + item, "item_id": item, "family": family,
            "status": status, "outcome": outcome, "released_labels": list(labels)}


def _verdict(released, finding):
    """The one column a single case lands in."""
    record = _rec("A1", "F3b", "ACCEPT" if released else "REJECT",
                  [released] if released else [])
    row = score([record], {"A1": frozenset({finding})})["F3b"]
    return [name for name in COUNTS if row[name]]


# ── the table in section 4 ───────────────────────────────────────────────────

@pytest.mark.parametrize("released,finding,expected", [
    (CORRELATION, CORRELATION, "correct"),
    (EXTRA, EXTRA, "correct"),
    (EXTRA, BOUNDARY, "false_label"),
    (EXTRA, "JOIN_TYPE_CONFUSION", "false_label"),
    (EXTRA, OTHER_CAUSE, "false_label"),
    (BOUNDARY, "MISSING_OR_WEAKENED_PREDICATE", "false_label"),
    (EXTRA, NO_LISTED_CAUSE, "unconfirmed"),
    (BOUNDARY, UNSTATED, "unconfirmed"),
    (CORRELATION, NO_LISTED_CAUSE, "false_label"),
    (EXTRA, NOT_WRONG, "false_label"),
    (EXTRA, AMBIGUOUS, "false_label"),
    (FIX_ONLY, BOUNDARY, "fix_only"),
    (FIX_ONLY, UNSTATED, "fix_only"),
    (FIX_ONLY, NOT_WRONG, "false_label"),
    (FIX_ONLY, AMBIGUOUS, "false_label"),
    (None, BOUNDARY, "no_answer"),
    (None, NOT_WRONG, "no_answer"),
])
def test_each_cell_of_the_rule(released, finding, expected):
    assert _verdict(released, finding) == [expected]


def test_every_released_diagnosis_must_match():
    record = _rec("A1", "F3a", "ACCEPT", [CORRELATION, "JOIN_TYPE_CONFUSION"])
    row = score([record], {"A1": frozenset({CORRELATION})})["F3a"]
    assert row["false_label"] == 1


def test_a_case_with_a_faulty_reference_is_dropped_and_counted():
    records = [_rec("A1", "F3c", "ACCEPT", [EXTRA]), _rec("A2", "F3c", "ACCEPT", [EXTRA])]
    result = score(records, {"A1": frozenset({REFERENCE_FAULT}), "A2": frozenset({EXTRA})})
    assert result["F3c"]["n"] == 1 and result["dropped"] == 1


# ── the numbers in section 5 ─────────────────────────────────────────────────

def test_the_rates_use_the_denominators_the_rule_gives():
    records = [_rec("A1", "F3b", "ACCEPT", [BOUNDARY]),      # correct
               _rec("A2", "F3b", "ACCEPT", [BOUNDARY]),      # wrong
               _rec("A3", "F3b", "ACCEPT", [BOUNDARY]),      # unconfirmed
               _rec("A4", "F3b", "ACCEPT", [FIX_ONLY]),      # fix only
               _rec("A5", "F3b", "REJECT")]                  # missed
    findings = {"A1": frozenset({BOUNDARY}), "A2": frozenset({EXTRA}),
                "A3": frozenset({UNSTATED}), "A4": frozenset({BOUNDARY}),
                "A5": frozenset({BOUNDARY})}

    row = score(records, findings)["F3b"]

    assert row["n"] == 5 == sum(row[name] for name in COUNTS)
    assert row["nameable"] == 4
    assert row["recall"] == pytest.approx(1 / 4)
    assert row["false_label_rate"] == pytest.approx(1 / 2)
    assert row["false_label_rate_worst"] == pytest.approx(2 / 3)
    assert row["fix_only_rate"] == pytest.approx(1 / 5)
    assert row["abstain_rate"] == pytest.approx(1 / 5)


def test_a_cause_the_system_has_no_name_for_is_not_in_recall():
    row = score([_rec("A1", "F3c", "REJECT")], {"A1": frozenset({OTHER_CAUSE})})["F3c"]
    assert row["nameable"] == 0 and row["recall"] is None


def test_every_way_of_giving_no_answer_is_an_abstention():
    records = [_rec("A1", "F3a", "REJECT"), _rec("A2", "F3a", "ABSTAIN"),
               _rec("A3", "F3a", status="model_abstained"),
               _rec("A4", "F3a", "ACCEPT", [CORRELATION])]
    findings = {"A1": frozenset({NO_LISTED_CAUSE}), "A2": frozenset({AMBIGUOUS}),
                "A3": frozenset({CORRELATION}), "A4": frozenset({CORRELATION})}

    row = score(records, findings)["F3a"]

    assert row["no_answer"] == 3
    assert row["abstention_precision"] == pytest.approx(2 / 3)


@pytest.mark.parametrize("finding", [EXTRA, OTHER_CAUSE, UNSTATED])
def test_holding_back_a_cause_that_could_be_known_is_not_a_good_abstention(finding):
    row = score([_rec("A1", "F3c", "REJECT")], {"A1": frozenset({finding})})["F3c"]
    assert row["abstention_precision"] == 0


def test_rates_without_cases_are_none():
    row = score([_rec("A1", "F3c", "ACCEPT", [FIX_ONLY])], {"A1": frozenset({EXTRA})})["F3c"]
    assert row["false_label_rate"] is None and row["abstention_precision"] is None


def test_scoring_refuses_an_unfinished_run():
    with pytest.raises(ScoreError, match="error"):
        score([_rec("A1", "F3a", status="error")], {"A1": frozenset({UNSTATED})})


def test_cases_without_a_settled_finding_are_counted_not_scored():
    records = [_rec("A1", "F3a", "REJECT"), _rec("A2", "F3a", "REJECT"),
               {**_rec("", "F3a", "REJECT"), "item_id": None}]
    result = score(records, {"A1": frozenset({UNSTATED})})
    assert result["F3a"]["n"] == 1 and result["not_scored"] == 2


# ── the command ──────────────────────────────────────────────────────────────

def _csv(path, fields, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(fields)
        w.writerows(rows)
    return str(path)


def test_the_command_scores_the_settled_labels_and_each_teacher_alone(
        tmp_path, monkeypatch, capsys):
    fields = ["item_id", "label", "notes"]
    one = _csv(tmp_path / "1.csv", fields, [["H1", "OTHER", "extra table"],
                                            ["H2", "MISSING_CORRELATED_REF", ""]])
    two = _csv(tmp_path / "2.csv", fields, [["H1", "WRONG_UNDIAGNOSED", ""],
                                            ["H2", "AMBIGUOUS", ""]])
    causes = _csv(tmp_path / "c.csv", ["rater", "item_id", "label", "note", "cause"],
                  [["1", "H1", "OTHER", "extra table", "EXTRA_JOIN"]])
    key = _csv(tmp_path / "k.csv", ["item_id", "run_item_id"], [["H1", "A7"], ["H2", "A8"]])
    records = [_rec("A7", "F3c", "ACCEPT", [EXTRA]), _rec("A8", "F3a", "ACCEPT", [CORRELATION])]
    monkeypatch.setattr(probe_score, "_cases", lambda path: records)

    probe_score.main(["run.jsonl", "--rater1", one, "--rater2", two,
                      "--causes", causes, "--key", key])

    out = json.loads(capsys.readouterr().out)
    assert out["unresolved"] == ["A8"]
    assert out["settled"]["F3c"]["unconfirmed"] == 1
    assert out["teacher_1_alone"]["all"]["correct"] == 2
    assert out["teacher_2_alone"]["F3a"]["false_label"] == 1
