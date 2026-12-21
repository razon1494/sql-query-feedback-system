"""Scoring the Sec. 9 probe (Table tab:feasibility) against adjudicated labels.

The draft's four quantities, per family: recall recovered (accepted diagnoses
matching the adjudicated label), the false-label rate among acceptances, the
abstention rate, and abstention precision (abstentions the panel marked
WRONG_UNDIAGNOSED or AMBIGUOUS). Raters use their own vocabulary
(PROTOCOL.md); it maps to system labels through DETERMINISTIC_TO_LABEL.
"""

import csv
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.probe_score import (                                   # noqa: E402
    ScoreError, agreement, read_sheet, resolve, score, to_run_ids,
)


def _rec(item, family, outcome=None, labels=(), status="decided"):
    return {"type": "case", "case_id": "c" + item, "item_id": item, "family": family,
            "status": status, "outcome": outcome, "released_labels": list(labels)}


def _write(tmp_path, name, rows):
    path = tmp_path / name
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["item_id", "task", "label", "confidence", "notes"])
        w.writeheader()
        for item, label in rows:
            w.writerow({"item_id": item, "task": "t", "label": label,
                        "confidence": "", "notes": ""})
    return str(path)


# ── reading and resolving sheets ─────────────────────────────────────────────

def test_a_sheet_keeps_every_label_in_order_and_skips_blank_rows(tmp_path):
    path = _write(tmp_path, "r1.csv", [("A001", "MISSING_WHERE; HAVING_vs_WHERE"),
                                       ("A002", "")])
    assert read_sheet(path) == {"A001": ("MISSING_WHERE", "HAVING_vs_WHERE")}


def test_a_label_outside_the_rater_vocabulary_is_refused(tmp_path):
    path = _write(tmp_path, "r1.csv", [("A001", "MISSING_WHERE_TYPO")])
    with pytest.raises(ScoreError, match="A001"):
        read_sheet(path)


def _key(tmp_path, text):
    path = tmp_path / "key.csv"
    path.write_text(text, encoding="utf-8")
    return str(path)


def test_a_series_sheet_is_scored_under_the_runs_item_ids(tmp_path):
    key = _key(tmp_path, "item_id,run_item_id\nH001,A074\nH002,A003\n")
    assert to_run_ids({"H001": ("OTHER",)}, key) == {"A074": ("OTHER",)}


def test_a_sheet_from_another_set_is_refused_by_the_key(tmp_path):
    key = _key(tmp_path, "item_id,run_item_id\nH001,A074\n")
    with pytest.raises(ScoreError, match="A001"):
        to_run_ids({"A001": ("OTHER",)}, key)


def test_a_key_without_run_ids_is_refused(tmp_path):
    with pytest.raises(ScoreError, match="run_item_id"):
        to_run_ids({}, _key(tmp_path, "item_id,family\nA001,F3a\n"))


def test_agreeing_primaries_resolve_and_disagreements_need_the_third_rater():
    one = {"A001": ("MISSING_WHERE",), "A002": ("OTHER",), "A003": ("AMBIGUOUS",)}
    two = {"A001": ("MISSING_WHERE", "OTHER"), "A002": ("WRONG_UNDIAGNOSED",),
           "A003": ("AMBIGUOUS",)}

    gold, unresolved = resolve(one, two)
    assert gold == {"A001": ("MISSING_WHERE",), "A003": ("AMBIGUOUS",)}
    assert unresolved == ["A002"]

    gold, unresolved = resolve(one, two, {"A002": ("WRONG_UNDIAGNOSED",)})
    assert gold["A002"] == ("WRONG_UNDIAGNOSED",) and unresolved == []


def test_agreement_reports_raw_agreement_and_kappa_on_primary_labels():
    one = {"A1": ("MISSING_WHERE",), "A2": ("OTHER",), "A3": ("MISSING_WHERE",),
           "A4": ("OTHER",)}
    two = {"A1": ("MISSING_WHERE",), "A2": ("OTHER",), "A3": ("OTHER",),
           "A4": ("OTHER",)}
    result = agreement(one, two)
    assert result["n"] == 4 and result["agree"] == 3
    assert result["kappa"] == pytest.approx(0.5)


# ── the four quantities ──────────────────────────────────────────────────────

def test_a_matching_acceptance_is_recall_and_a_mismatch_is_a_false_label():
    records = [_rec("A1", "F3b", "ACCEPT", ["MISSING_OR_WEAKENED_PREDICATE"]),
               _rec("A2", "F3b", "ACCEPT", ["MISSING_OR_WEAKENED_PREDICATE"]),
               _rec("A3", "F3b", "REJECT")]
    gold = {"A1": ("MISSING_WHERE",), "A2": ("HAVING_vs_WHERE",), "A3": ("MISSING_WHERE",)}

    row = score(records, gold)["F3b"]

    assert row["n"] == 3 and row["diagnosable"] == 3
    assert row["correct"] == 1 and row["false_label"] == 1
    assert row["recall"] == pytest.approx(1 / 3)
    assert row["false_label_rate"] == pytest.approx(1 / 2)


def test_any_label_on_a_correct_alternative_is_a_false_label():
    records = [_rec("A1", "F3c", "ACCEPT", ["JOIN_TYPE_CONFUSION"])]
    row = score(records, {"A1": ("CORRECT_ALTERNATIVE",)})["F3c"]
    assert row["false_label"] == 1 and row["diagnosable"] == 0


def test_every_case_that_releases_no_label_is_an_abstention():
    records = [_rec("A1", "F3a", "REJECT"), _rec("A2", "F3a", "ABSTAIN"),
               _rec("A3", "F3a", status="model_abstained"),
               _rec("A4", "F3a", "ACCEPT", ["CORRELATION_ERROR"])]
    gold = {"A1": ("WRONG_UNDIAGNOSED",), "A2": ("AMBIGUOUS",),
            "A3": ("MISSING_CORRELATED_REF",), "A4": ("MISSING_CORRELATED_REF",)}

    row = score(records, gold)["F3a"]

    assert row["abstained"] == 3
    assert row["abstain_rate"] == pytest.approx(3 / 4)
    assert row["abstention_precision"] == pytest.approx(2 / 3)


def test_other_labels_are_set_aside_by_default_and_counted_on_request():
    records = [_rec("A1", "F3c", "ACCEPT", ["Other-Extraneous-Join"])]
    gold = {"A1": ("OTHER",)}

    default = score(records, gold)["F3c"]
    assert default["other_accepted"] == 1
    assert default["correct"] == default["false_label"] == 0

    counted = score(records, gold, other_matches=("OTHER",))["F3c"]
    assert counted["correct"] == 1


def test_scoring_refuses_an_unfinished_run():
    with pytest.raises(ScoreError, match="error"):
        score([_rec("A1", "F3a", status="error")], {"A1": ("OTHER",)})


def test_cases_without_an_adjudicated_label_are_counted_not_scored():
    records = [_rec("A1", "F3a", "REJECT"), _rec("A2", "F3a", "REJECT"),
               {**_rec("", "F3a", "REJECT"), "item_id": None}]
    result = score(records, {"A1": ("OTHER",)})
    assert result["F3a"]["n"] == 1 and result["unlabelled"] == 2
