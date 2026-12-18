"""Stage 4 (Phase 1.6): evidence-preserving rendering.

The renderer receives only accepted diagnoses, and "every factual statement
must map to a verified claim" (Sec. 5.4). So the property under test is
traceability: every sentence a student sees names the verified item it rests
on, a FALSE or UNKNOWN claim never produces a sentence, an abstention never
carries a misconception label, and the release level controls how much is
revealed without changing the facts (Sec. 7.5).
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.acceptance import ABSTAIN, ACCEPT, REJECT, Decision        # noqa: E402
from backend.evidence import EvidenceItem                             # noqa: E402
from backend.hypothesis import CLAIM_TYPES, parse_hypothesis           # noqa: E402
from backend.rendering import (                                       # noqa: E402
    CLAIM_TEMPLATES, ReleasePolicy, audit_record, render_instructor, render_student,
)
from backend.verification import (                                    # noqa: E402
    FALSE, TRUE, UNKNOWN, ClaimResult, RepairResult, VerificationReport,
)

STUDENT = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
           "WHERE t.CourseID = 'CS360')")
REFERENCE = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
             "WHERE t.StuID = s.StuID AND t.CourseID = 'CS360')")
CLAIMS = [{"type": "uncorrelated_existential", "student_block": "S2"},
          {"type": "instance_discriminates", "instance": "cex.gen.3"}]
REPAIR = {"type": "add_correlation", "target_block": "S2",
          "candidate_predicate": "t.StuID = s.StuID"}
CEX = EvidenceItem("cex.gen.3", "generated_instance", {
    "instance": {"id": "cex.gen.3", "base": "main.db", "mutations": [
        {"sql": "DELETE FROM [takes] WHERE rowid = 2", "description": "row 2 of takes removed"}]},
    "comparison": {"extra_rows": [{"0:Name": "Bob"}], "missing_rows": []}})


def _hyp(claims=CLAIMS, repair=REPAIR, hint_plan=None, label="CORRELATION_ERROR"):
    return parse_hypothesis({
        "labels": [label], "claims": claims, "evidence_ids": {label: ["x"]},
        "repair": repair, "confidence": 0.9, "recommendation": "accept",
        "hint_plan": hint_plan or [{"text": "Model prose that says Bob is enrolled.",
                                    "supported_by": [0]}],
    }, None)


def _report(verdicts=(TRUE, TRUE), repair=TRUE):
    claims = tuple(ClaimResult(i, c["type"], v, "E_str" if i == 0 else "E_cex", "r")
                   for i, (c, v) in enumerate(zip(CLAIMS, verdicts)))
    rep = RepairResult(repair, "E_cex", True, "r",
                       "SELECT ... t.StuID = s.StuID ...") if repair else None
    return VerificationReport(claims, rep, (CEX,))


def _decision(outcome=ACCEPT, labels=("CORRELATION_ERROR",), report=None):
    return Decision(outcome, ("CORRELATION_ERROR",),
                    labels if outcome == ACCEPT else (), "E_cex" if outcome == ACCEPT else None,
                    False, ("r",), report or _report())


def _render(level, decision=None, hyp=None):
    decision = decision or _decision()
    return render_student(decision, hyp or _hyp(), decision.report, STUDENT, level)


# ── coverage ────────────────────────────────────────────────────────────────

def test_every_claim_type_has_a_template():
    assert set(CLAIM_TEMPLATES) == set(CLAIM_TYPES)


# ── traceability ─────────────────────────────────────────────────────────────

def test_every_sentence_names_what_it_rests_on():
    feedback = _render(4)
    assert feedback.sentences
    for sentence in feedback.sentences:
        assert sentence.supported_by, sentence.text


def test_the_model_prose_never_reaches_the_student():
    for level in (1, 2, 3, 4):
        assert "Bob is enrolled" not in _render(level).text


def test_an_unverified_claim_produces_no_sentence():
    report = _report(verdicts=(UNKNOWN, TRUE))
    feedback = _render(4, _decision(report=report))
    assert not any("claim:0" in s.supported_by for s in feedback.sentences)


def test_an_unverified_repair_is_never_offered():
    report = _report(repair=UNKNOWN)
    assert "t.StuID = s.StuID" not in _render(4, _decision(report=report)).text


# ── release levels ───────────────────────────────────────────────────────────

def test_level_one_names_the_concept_and_nothing_else():
    feedback = _render(1)
    assert len(feedback.sentences) == 1
    assert feedback.label == "CORRELATION_ERROR"


def test_each_level_reveals_more_without_dropping_anything():
    texts = [_render(level).text for level in (1, 2, 3, 4)]
    for lower, higher in zip(texts, texts[1:]):
        assert higher.startswith(lower) and len(higher) > len(lower)


def test_level_two_locates_the_block_in_student_terms():
    text = _render(2).text
    assert "EXISTS" in text and "S2" not in text


def test_level_three_shows_the_counterexample():
    text = _render(3).text
    assert "row 2 of takes removed" in text and "Bob" in text


def test_level_four_offers_the_verified_repair():
    assert "t.StuID = s.StuID" in _render(4).text
    assert "t.StuID = s.StuID" not in _render(3).text


def test_the_hint_plan_orders_what_is_revealed_within_a_level():
    # The release ladder wins across levels (each level extends the one below);
    # the model's plan decides the order of facts released at the same level.
    claims = [{"type": "instance_discriminates", "instance": "cex.gen.3"},
              {"type": "instance_discriminates", "instance": "main"}]
    plan = [{"text": "x", "supported_by": [1]}, {"text": "y", "supported_by": [0]}]
    report = VerificationReport(
        tuple(ClaimResult(i, c["type"], TRUE, "E_cex", "r") for i, c in enumerate(claims)),
        None, (CEX,))
    hyp = _hyp(claims=claims, repair=None, hint_plan=plan)
    feedback = _render(3, _decision(report=report), hyp)
    cited = [s.supported_by for s in feedback.sentences[1:]]
    assert cited.index(("claim:1",)) < cited.index(("claim:0",))


def test_the_release_policy_advances_with_attempts():
    policy = ReleasePolicy(max_level=3, attempts_per_level=2)
    assert [policy.level_for(a) for a in (1, 2, 3, 4, 5, 9)] == [1, 1, 2, 2, 3, 3]


# ── abstention and rejection ─────────────────────────────────────────────────

def test_an_abstention_carries_verified_facts_but_no_label():
    feedback = _render(4, _decision(ABSTAIN))
    assert feedback.label is None
    assert "outer query" in feedback.text            # the verified structural fact
    assert "t.StuID = s.StuID" not in feedback.text  # a repair implies a diagnosis
    assert "evaluated once for the whole query" not in feedback.text


def test_a_rejection_says_only_that_the_query_is_wrong():
    report = _report(verdicts=(TRUE, FALSE))
    feedback = _render(4, _decision(REJECT, report=report))
    assert feedback.label is None and len(feedback.sentences) == 1


# ── instructor trace and audit record ───────────────────────────────────────

def test_the_audit_names_the_candidate_only_rule_for_an_unowned_label():
    # Amendment 2: an instructor must see why HAVING_WHERE_CONFUSION was
    # accepted at all, and that only a candidate cause could be released.
    from backend.rendering import _rule_dict
    rule = _rule_dict("HAVING_WHERE_CONFUSION")
    assert rule["candidate_only"] is True and rule["min_rung"] == "E_exe"
    assert rule["source"].startswith("Amendment 2")
    assert _rule_dict("CORRELATION_ERROR")["candidate_only"] is False


def test_the_instructor_trace_carries_the_whole_story():
    decision = _decision()
    trace = render_instructor(decision, _hyp(), decision.report, STUDENT, REFERENCE)
    assert trace["outcome"] == ACCEPT and trace["acceptance_rule"]["min_rung"] == "E_str"
    assert [b["id"] for b in trace["student_blocks"]] == ["S1", "S2"]
    assert trace["counterexamples"][0]["id"] == "cex.gen.3"
    assert trace["model_hint_plan"][0]["verified_for_students"] is False
    assert set(trace["feedback_by_level"]) == {1, 2, 3, 4}


def test_the_audit_record_has_every_component_of_rho():
    decision = _decision()
    record = audit_record(task={"id": "T1", "question": "Who took CS360?"},
                          student_sql=STUDENT, reference_sql=REFERENCE,
                          evidence_ids=["str.parse.student", "cex.gen.3"],
                          hypothesis=_hyp(), decision=decision, level=3,
                          model_version="stub-0")
    assert set(record) == {"T", "q_s", "E", "h", "V", "A", "F", "nu"}
    assert record["nu"]["model"] == "stub-0"
    json.dumps(record)


# ── no sentence says the same thing twice ────────────────────────────────────

BOUNDARY_SQL = "SELECT count(*) FROM cars_data WHERE Cylinders >= 4"
BOUNDARY_CLAIM = {"type": "repair_eliminates_divergence",
                  "student_predicate": "Cylinders >= 4", "reference_predicate": "Cylinders > 4"}


def _boundary(candidate):
    from backend.rendering import REPAIR_ITEM
    hyp = parse_hypothesis({
        "labels": ["MISSING_OR_WEAKENED_PREDICATE"], "claims": [BOUNDARY_CLAIM],
        "evidence_ids": {"MISSING_OR_WEAKENED_PREDICATE": ["x"]},
        "repair": {"type": "replace_predicate", "target_block": "S1",
                   "student_predicate": "Cylinders >= 4", "candidate_predicate": candidate},
        "confidence": 0.9, "recommendation": "accept",
        "hint_plan": [{"text": "t", "supported_by": [0]}]}, None)
    report = VerificationReport(
        (ClaimResult(0, BOUNDARY_CLAIM["type"], TRUE, "E_exe", "r"),),
        RepairResult(TRUE, "E_exe", True, "r", "SELECT ..."), ())
    decision = Decision(ACCEPT, ("MISSING_OR_WEAKENED_PREDICATE",),
                        ("MISSING_OR_WEAKENED_PREDICATE",), "E_exe", False, ("r",), report)
    return render_student(decision, hyp, report, BOUNDARY_SQL, 4), REPAIR_ITEM


def test_a_repair_that_restates_a_verified_claim_is_said_once():
    feedback, repair_item = _boundary("Cylinders  >  4")

    assert feedback.text.count("Cylinders > 4") == 1
    [sentence] = [s for s in feedback.sentences if "Cylinders > 4" in s.text]
    assert set(sentence.supported_by) == {"claim:0", repair_item}


def test_a_repair_that_differs_from_the_claim_keeps_both_sentences():
    feedback, _ = _boundary("Cylinders > 5")

    assert "Cylinders > 4" in feedback.text and "Cylinders > 5" in feedback.text


def test_shown_predicates_collapse_spacing_but_not_inside_literals():
    from backend.rendering import _tidy
    assert _tidy("count(*)  >  2") == "count(*) > 2"
    assert _tidy("name  =  'New  York'") == "name = 'New  York'"
    assert _tidy('sex  =  "M  F"') == 'sex = "M  F"'
