"""Phase 4: the perfect-proposer ceiling.

The ceiling hands the real verifier and acceptance rule the answer a perfect
model would give, built from the reference and the student query, so that a
low acceptance count can be blamed on the model or on the architecture with
evidence. The properties pinned here are the ones that would make it lie:

* the answer built for each family is the one the corruption calls for, with
  the student's own spelling of the predicate, so the verifier can place it;
* a case the answer cannot be written for is counted as such, never guessed;
* the outcome comes from the same decision path a model answer takes.
"""
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.probe import ProbeCase, case_bundle, load_cases        # noqa: E402
from backend.probe_ceiling import (                                 # noqa: E402
    NoOracle, ceiling_case, oracle_hypothesis, tabulate,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN_DB = os.path.join(REPO, "database", "main.db")

IN_REF = ("SELECT s.Name FROM Students s WHERE s.StuID IN "
          "(SELECT t.StuID FROM Takes t WHERE t.CourseID = 'CS360')")
EXISTS_STU = ("SELECT s.Name FROM Students s WHERE EXISTS "
              "(SELECT t.StuID FROM Takes t WHERE t.CourseID = 'CS360')")
WEAK_REF = "SELECT StuID FROM Students WHERE Age  >=  22"
WEAK_STU = "SELECT StuID FROM Students WHERE Age  >  22"
JOIN_REF = "SELECT count(*) FROM Students"
JOIN_STU = "SELECT count(*) FROM Students JOIN Takes ON Takes.StuID = Students.StuID"


def _entry(family, gold, wrong):
    return {"family": family, "db_id": "university", "sqlite_path": MAIN_DB,
            "edge_db_paths": [], "gold_sql": gold, "wrong_sql": wrong,
            "question": "q", "problem_type": "SUBQUERY", "outcome": "RESIDUAL",
            "split": "university", "operator": "op"}


@pytest.fixture
def cases(tmp_path):
    entries = [_entry("F3a", IN_REF, EXISTS_STU), _entry("F3b", WEAK_REF, WEAK_STU),
               _entry("F3c", JOIN_REF, JOIN_STU)]
    corpus_path, sample_path = tmp_path / "corpus.json", tmp_path / "sample.json"
    corpus_path.write_text(json.dumps(entries))
    sample_path.write_text(json.dumps([]))
    return {c.family: c for c in load_cases(str(corpus_path), str(sample_path))[0]}


def _hypothesis(case):
    bundle, _, _ = case_bundle(case.entry)
    return oracle_hypothesis(case.entry, bundle)


# ── the answer built per family ──────────────────────────────────────────────

def test_an_uncorrelated_exists_gets_the_missing_correlation(cases):
    hyp = _hypothesis(cases["F3a"])
    assert hyp.labels == ("CORRELATION_ERROR",)
    assert hyp.claims[0]["type"] == "uncorrelated_existential"
    assert hyp.repair["type"] == "add_correlation"
    assert hyp.repair["candidate_predicate"] == "t.StuID = s.StuID"


def test_a_weakened_comparison_is_swapped_back_in_the_students_spelling(cases):
    hyp = _hypothesis(cases["F3b"])
    assert hyp.repair["type"] == "replace_predicate"
    assert hyp.repair["student_predicate"] == "Age  >  22"
    assert hyp.repair["candidate_predicate"] == "Age >= 22"


def test_an_extra_join_is_removed(cases):
    hyp = _hypothesis(cases["F3c"])
    assert hyp.labels == ("Other-Extraneous-Join",)
    # Block tables are lowercased; remove_join matches the name case-blind.
    assert hyp.repair == {"type": "remove_join", "target_block": "S1", "table": "takes"}


# ── answers that cannot be written ───────────────────────────────────────────

@pytest.mark.parametrize("family, gold, wrong, why", [
    ("F3a", "SELECT Name FROM Students WHERE StuID IN (SELECT StuID FROM Students)",
     "SELECT Name FROM Students WHERE EXISTS (SELECT StuID FROM Students)", "share a name"),
    ("F3b", "SELECT StuID FROM Students WHERE Age >= 22 AND Age <= 30",
     "SELECT StuID FROM Students WHERE Age > 22 AND Age < 30", "2 changed comparisons"),
    ("F3c", JOIN_STU, JOIN_STU, "no extra joined table"),
])
def test_a_case_with_no_writable_answer_says_why(family, gold, wrong, why):
    entry = _entry(family, gold, wrong)
    bundle, _, _ = case_bundle(entry)
    with pytest.raises(NoOracle, match=why):
        oracle_hypothesis(entry, bundle)


# ── outcomes ─────────────────────────────────────────────────────────────────

def test_each_answer_goes_through_the_real_decision(cases):
    rows = {f: ceiling_case(c) for f, c in cases.items()}
    assert rows["F3a"]["outcome"] == "ACCEPT"
    assert rows["F3a"]["released_labels"] == ["CORRELATION_ERROR"]
    # One hypothesis has no rival, so a repair-only label is a candidate cause.
    assert rows["F3b"]["released_labels"] == ["Other-Candidate-Cause"]
    assert rows["F3c"]["released_labels"] == ["Other-Extraneous-Join"]
    assert all(r["reasons"] for r in rows.values())


def test_an_unwritable_case_is_counted_not_decided():
    case = ProbeCase("x", None, "F3c", "university", _entry("F3c", JOIN_STU, JOIN_STU))
    row = ceiling_case(case)
    assert row["outcome"] == "NO_ORACLE" and row["released_labels"] == []
    assert "no extra joined table" in row["reasons"][0]


def test_the_table_counts_released_labels_per_family():
    rows = [{"family": "F3a", "outcome": "ACCEPT", "released_labels": ["CORRELATION_ERROR"]},
            {"family": "F3a", "outcome": "NO_ORACLE", "released_labels": []},
            {"family": "F3c", "outcome": "ABSTAIN", "released_labels": []}]
    table = tabulate(rows)
    assert table["F3a"] == {"n": 2, "ACCEPT:CORRELATION_ERROR": 1, "NO_ORACLE": 1}
    assert table["all"]["n"] == 3 and table["all"]["ABSTAIN"] == 1
