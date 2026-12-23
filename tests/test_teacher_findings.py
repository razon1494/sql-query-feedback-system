"""Reading, coding and settling the teachers' sheets (backend/SCORING_RULE.md, 1-3)."""

import csv
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.teacher_findings import (                              # noqa: E402
    AMBIGUOUS, NOT_WRONG, NO_LISTED_CAUSE, OTHER_CAUSE, REFERENCE_FAULT, UNSTATED,
    ScoreError, code_findings, main, read_causes, read_sheet, settle, to_run_ids,
    write_notes_file,
)

EXTRA = "Other-Extraneous-Join"
BOUNDARY = "Other-Predicate-Boundary"
CORRELATION = "CORRELATION_ERROR"


def _sheet(tmp_path, name, rows):
    path = tmp_path / name
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["item_id", "task", "submission_query",
                                          "label", "confidence", "notes"])
        w.writeheader()
        for item, label, note in rows:
            w.writerow({"item_id": item, "task": "SECRET TASK",
                        "submission_query": "SECRET QUERY", "label": label,
                        "confidence": "", "notes": note})
    return str(path)


def _findings(tmp_path, rows, causes=None):
    """Item -> finding for one teacher; `causes` maps item to its code."""
    sheet = read_sheet(_sheet(tmp_path, "s.csv", rows))
    return code_findings(1, sheet, {(1, k): v for k, v in (causes or {}).items()})


def _settle(one, two, third=None):
    settled, unresolved = settle({"H1": frozenset(one)}, {"H1": frozenset(two)},
                                 {"H1": frozenset(third)} if third else None)
    return settled.get("H1"), unresolved


# ── reading ──────────────────────────────────────────────────────────────────

def test_a_sheet_keeps_labels_in_order_with_the_note_and_skips_blank_rows(tmp_path):
    path = _sheet(tmp_path, "s.csv", [("H1", "MISSING_WHERE; HAVING_vs_WHERE", " why "),
                                      ("H2", "", "a note alone is not a label")])
    sheet = read_sheet(path)
    assert set(sheet) == {"H1"}
    assert sheet["H1"].labels == ("MISSING_WHERE", "HAVING_vs_WHERE")
    assert sheet["H1"].note == "why"


def test_a_label_outside_the_vocabulary_is_refused(tmp_path):
    with pytest.raises(ScoreError, match="H1"):
        read_sheet(_sheet(tmp_path, "s.csv", [("H1", "MISSING_WHERE_TYPO", "")]))


def test_a_repeated_item_is_refused(tmp_path):
    with pytest.raises(ScoreError, match="H1"):
        read_sheet(_sheet(tmp_path, "s.csv", [("H1", "OTHER", ""), ("H1", "AMBIGUOUS", "")]))


def _key(tmp_path, text):
    path = tmp_path / "key.csv"
    path.write_text(text, encoding="utf-8")
    return str(path)


def test_findings_are_translated_to_the_runs_item_ids(tmp_path):
    key = _key(tmp_path, "item_id,run_item_id\nH001,A074\nH002,A003\n")
    assert to_run_ids({"H001": frozenset({EXTRA})}, key) == {"A074": frozenset({EXTRA})}


def test_a_sheet_from_another_set_is_refused_by_the_key(tmp_path):
    key = _key(tmp_path, "item_id,run_item_id\nH001,A074\n")
    with pytest.raises(ScoreError, match="A001"):
        to_run_ids({"A001": frozenset({EXTRA})}, key)


def test_a_key_without_run_ids_is_refused(tmp_path):
    with pytest.raises(ScoreError, match="run_item_id"):
        to_run_ids({}, _key(tmp_path, "item_id,family\nA001,F3a\n"))


# ── coding the notes ─────────────────────────────────────────────────────────

def test_the_notes_file_shows_the_note_and_label_but_no_query(tmp_path):
    sheet = read_sheet(_sheet(tmp_path, "s.csv", [("H1", "OTHER", "needless join"),
                                                  ("H2", "MISSING_WHERE", "")]))
    out = tmp_path / "causes.csv"

    assert write_notes_file({1: sheet}, str(out)) == 1

    text = out.read_text(encoding="utf-8-sig")
    assert "needless join" in text and "SECRET" not in text and "H2" not in text


def test_the_notes_file_never_replaces_coding_already_done(tmp_path):
    out = tmp_path / "causes.csv"
    out.write_text("done", encoding="utf-8")
    with pytest.raises(ScoreError, match="exists"):
        write_notes_file({1: {}}, str(out))
    assert out.read_text(encoding="utf-8") == "done"


def test_codes_are_read_back_and_an_unknown_code_is_refused(tmp_path):
    path = tmp_path / "causes.csv"
    path.write_text("rater,item_id,label,note,cause\n1,H1,OTHER,x,EXTRA_JOIN\n",
                    encoding="utf-8")
    assert read_causes(str(path)) == {(1, "H1"): "EXTRA_JOIN"}

    path.write_text("rater,item_id,label,note,cause\n1,H1,OTHER,x,JOINS\n", encoding="utf-8")
    with pytest.raises(ScoreError, match="JOINS"):
        read_causes(str(path))


def test_an_uncoded_note_stops_the_scoring(tmp_path):
    with pytest.raises(ScoreError, match="H1"):
        _findings(tmp_path, [("H1", "OTHER", "needless join")])


@pytest.mark.parametrize("item", ["H1", "H9"])
def test_a_code_with_no_note_behind_it_is_refused(tmp_path, item):
    with pytest.raises(ScoreError, match=item):
        _findings(tmp_path, [("H1", "OTHER", "")], {item: "EXTRA_JOIN"})


@pytest.mark.parametrize("label,cause,expected", [
    ("MISSING_CORRELATED_REF", None, {CORRELATION}),
    ("OTHER", None, {UNSTATED}),
    ("WRONG_UNDIAGNOSED", None, {NO_LISTED_CAUSE}),
    ("OTHER", "NONE", {UNSTATED}),
    ("OTHER", "EXTRA_JOIN", {EXTRA}),
    ("WRONG_UNDIAGNOSED", "BOUNDARY", {BOUNDARY}),
    ("OTHER", "OTHER_CAUSE", {OTHER_CAUSE}),
    ("MISSING_WHERE", "BOUNDARY", {"MISSING_OR_WEAKENED_PREDICATE", BOUNDARY}),
    ("CORRECT_ALTERNATIVE", None, {NOT_WRONG}),
    ("AMBIGUOUS", None, {AMBIGUOUS}),
    ("AMBIGUOUS", "REFERENCE_FAULT", {REFERENCE_FAULT}),
])
def test_a_label_and_its_note_make_one_finding(tmp_path, label, cause, expected):
    rows = [("H1", label, "a note" if cause else "")]
    causes = {"H1": cause} if cause else {}
    assert _findings(tmp_path, rows, causes) == {"H1": frozenset(expected)}


# ── settling ─────────────────────────────────────────────────────────────────

def test_what_both_teachers_gave_is_the_finding_whatever_its_position():
    assert _settle({"EXISTENTIAL_MEMBERSHIP_CONFUSION", CORRELATION}, {CORRELATION}) == (
        frozenset({CORRELATION}), [])


def test_a_disagreement_needs_the_third_teacher():
    assert _settle({CORRELATION}, {AMBIGUOUS}) == (None, ["H1"])
    assert _settle({CORRELATION}, {AMBIGUOUS}, {AMBIGUOUS}) == (frozenset({AMBIGUOUS}), [])


def test_a_third_answer_does_not_overrule_two_teachers_who_agree():
    assert _settle({CORRELATION}, {CORRELATION}, {AMBIGUOUS}) == (frozenset({CORRELATION}), [])


@pytest.mark.parametrize("other", [NO_LISTED_CAUSE, UNSTATED])
def test_a_cause_only_one_teacher_states_is_not_taken_as_settled(other):
    assert _settle({EXTRA}, {other}) == (frozenset({UNSTATED}), [])
    assert _settle({other}, {EXTRA}) == (frozenset({UNSTATED}), [])


def test_the_third_teacher_can_confirm_a_cause_only_one_stated():
    assert _settle({EXTRA}, {NO_LISTED_CAUSE}, {EXTRA}) == (frozenset({EXTRA}), [])


def test_two_different_stated_causes_stay_unresolved():
    assert _settle({EXTRA}, {BOUNDARY}) == (None, ["H1"])


def test_a_listed_label_against_an_unlisted_cause_stays_unresolved():
    assert _settle({"JOIN_TYPE_CONFUSION"}, {NO_LISTED_CAUSE}) == (None, ["H1"])


def test_an_item_only_one_teacher_labelled_is_not_settled():
    assert settle({"H1": frozenset({EXTRA})}, {}) == ({}, [])


def test_the_command_writes_every_teachers_notes(tmp_path):
    one = _sheet(tmp_path, "1.csv", [("H1", "OTHER", "n1")])
    two = _sheet(tmp_path, "2.csv", [("H1", "WRONG_UNDIAGNOSED", "n2")])
    out = tmp_path / "causes.csv"

    main(["--rater1", one, "--rater2", two, "--out", str(out)])

    with open(out, newline="", encoding="utf-8-sig") as f:
        assert [(r["rater"], r["note"], r["cause"]) for r in csv.DictReader(f)] == [
            ("1", "n1", ""), ("2", "n2", "")]
