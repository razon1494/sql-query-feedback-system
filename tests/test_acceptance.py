"""Phase 1.5: the acceptance rule, Eq. (5), and the decision procedure.

    A(h, E) = REJECT   if some required claim is verified FALSE
              ACCEPT   if E |= h and sigma(h, E) >= tau_M
              ABSTAIN  otherwise

The tests pin the three commitments the draft makes about this rule: the
reject clause is evaluated first; acceptance depends on independently computed
support and never on the model's confidence or recommendation; and a
rejection is permanent (Theorem 3), so a rejected hypothesis is never probed
for more evidence.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.acceptance import (                                      # noqa: E402
    ABSTAIN, ACCEPT, CONTRACTS, DOWNGRADED_LABEL, REJECT, acceptance_path, contract_for,
    decide, decide_all, hybrid_output,
)
from backend.hypothesis import LABELS, UNCERTAIN, parse_hypothesis     # noqa: E402
from backend.verification import (                                    # noqa: E402
    FALSE, TRUE, UNKNOWN, ClaimResult, RepairResult, VerificationReport,
)


def _hyp(labels, claims=(), repair=None, confidence=0.9, recommendation="accept"):
    return parse_hypothesis({
        "labels": list(labels), "claims": list(claims),
        "evidence_ids": {} if labels == [UNCERTAIN] else {l: ["x"] for l in labels},
        "repair": repair, "confidence": confidence, "recommendation": recommendation,
    }, None)


def _claim(i, kind, verdict=TRUE, rung="E_str"):
    return ClaimResult(i, kind, verdict, rung if verdict != UNKNOWN else None, "test")


def _report(claims=(), repair=None):
    return VerificationReport(tuple(claims), repair)


def _repair(verdict=TRUE, rung="E_exe"):
    return RepairResult(verdict, rung if verdict != UNKNOWN else None, True, "test", "SELECT 1")


CORR_CLAIMS = [{"type": "uncorrelated_existential", "student_block": "S2"},
               {"type": "instance_discriminates", "instance": "main"}]
REPAIR = {"type": "replace_predicate", "target_block": "S1",
          "student_predicate": "a > 1", "candidate_predicate": "a >= 1"}


# ── the contracts ────────────────────────────────────────────────────────────

def test_every_vocabulary_label_has_a_contract_entry():
    # None is a real answer (no LLM acceptance path); a missing key is a bug.
    assert set(LABELS) <= set(CONTRACTS)


def test_uncertain_is_never_accepted():
    decision = decide(_hyp([UNCERTAIN]), _report())
    assert decision.outcome == ABSTAIN


def test_residual_labels_get_a_contract():
    assert contract_for("Other-Predicate-Boundary") is not None
    assert contract_for("Other-Anything") is not None
    assert contract_for("NOT_A_LABEL") is None


# ── Eq. (5) ──────────────────────────────────────────────────────────────────

def test_a_supported_correlation_diagnosis_is_accepted():
    report = _report([_claim(0, "uncorrelated_existential"),
                      _claim(1, "instance_discriminates", rung="E_exe")])
    decision = decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS), report)
    assert decision.outcome == ACCEPT
    assert decision.labels == ("CORRELATION_ERROR",)
    assert decision.sigma == "E_exe"


def test_the_reject_clause_is_evaluated_first():
    # A third, supporting claim does not rescue a hypothesis with a false one.
    claims = CORR_CLAIMS + [{"type": "instance_discriminates", "instance": "cex.gen.1"}]
    report = _report([_claim(0, "uncorrelated_existential"),
                      _claim(1, "instance_discriminates", FALSE, "E_exe"),
                      _claim(2, "instance_discriminates", rung="E_cex")])
    assert decide(_hyp(["CORRELATION_ERROR"], claims), report).outcome == REJECT


def test_a_false_repair_rejects():
    report = _report([_claim(0, "uncorrelated_existential"),
                      _claim(1, "instance_discriminates", rung="E_exe")], _repair(FALSE))
    hyp = _hyp(["CORRELATION_ERROR"], CORR_CLAIMS,
               {"type": "add_correlation", "target_block": "S2", "candidate_predicate": "a = b"})
    assert decide(hyp, report).outcome == REJECT


def test_structure_alone_is_not_enough_for_a_correlation_diagnosis():
    report = _report([_claim(0, "uncorrelated_existential")])
    decision = decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS[:1]), report)
    assert decision.outcome == ABSTAIN


def test_an_unknown_claim_abstains_rather_than_rejects():
    report = _report([_claim(0, "uncorrelated_existential", UNKNOWN),
                      _claim(1, "instance_discriminates", rung="E_exe")])
    assert decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS), report).outcome == ABSTAIN


def test_confidence_and_recommendation_carry_no_weight():
    report = _report([_claim(0, "uncorrelated_existential"),
                      _claim(1, "instance_discriminates", rung="E_exe")])
    sure = decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS, confidence=0.99), report)
    unsure = decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS, confidence=0.01,
                         recommendation="abstain"), report)
    assert sure.outcome == unsure.outcome == ACCEPT


def test_the_minimum_rung_is_enforced():
    claims = [{"type": "join_type_difference", "student_join": "INNER", "reference_join": "LEFT"},
              {"type": "unmatched_key_counterexample", "instance": "main", "unmatched_key": "D9"}]
    on_main = _report([_claim(0, "join_type_difference"),
                       _claim(1, "unmatched_key_counterexample", rung="E_exe")])
    on_cex = _report([_claim(0, "join_type_difference"),
                      _claim(1, "unmatched_key_counterexample", rung="E_cex")])
    assert decide(_hyp(["JOIN_TYPE_CONFUSION"], claims), on_main).outcome == ABSTAIN
    assert decide(_hyp(["JOIN_TYPE_CONFUSION"], claims), on_cex).outcome == ACCEPT


GROUPING = [{"type": "grouping_clause_present", "block": "S1", "present": False}]


def test_a_label_with_no_checkable_obligation_is_only_a_candidate_cause():
    # Amendment 2: the label cannot be checked, but a verified local repair can,
    # so the repair is released under Other-Candidate-Cause, never the label.
    report = _report([_claim(0, "grouping_clause_present")], _repair())
    decision = decide(_hyp(["GROUPING_ERROR"], GROUPING, REPAIR), report)
    assert decision.outcome == ACCEPT and decision.downgraded
    assert decision.labels == (DOWNGRADED_LABEL,)


def test_a_label_with_no_checkable_obligation_stays_unnamed_even_when_it_discriminates():
    rival = (_hyp(["MISSING_JOIN_CONDITION"], (), REPAIR), _report((), _repair(FALSE)))
    decision = decide(_hyp(["GROUPING_ERROR"], GROUPING, REPAIR),
                      _report([_claim(0, "grouping_clause_present")], _repair()),
                      competitors=[rival])
    assert decision.outcome == ACCEPT and decision.labels == (DOWNGRADED_LABEL,)


def test_a_label_with_no_checkable_obligation_and_no_verified_repair_abstains():
    report = _report([_claim(0, "grouping_clause_present")])
    decision = decide(_hyp(["GROUPING_ERROR"], GROUPING), report)
    assert decision.outcome == ABSTAIN
    assert any("no acceptance path" in r for r in decision.reasons)


def test_the_acceptance_path_marks_unowned_labels_candidate_only():
    contract, candidate_only = acceptance_path("HAVING_WHERE_CONFUSION")
    assert contract is not None and candidate_only
    assert acceptance_path("CORRELATION_ERROR") == (contract_for("CORRELATION_ERROR"), False)
    assert acceptance_path("NOT_A_LABEL") == (None, False)


# ── independent support per label (Sec. 8.2) ─────────────────────────────────

def test_one_claim_cannot_support_two_labels():
    claims = [{"type": "uncorrelated_existential", "student_block": "S2"},
              {"type": "instance_discriminates", "instance": "cex.gen.1"},
              {"type": "task_expresses_universal_coverage", "source": "task"}]
    results = [_claim(0, "uncorrelated_existential"),
               _claim(1, "instance_discriminates", rung="E_cex"),
               _claim(2, "task_expresses_universal_coverage")]
    labels = ["CORRELATION_ERROR", "QUANTIFICATION_ERROR"]
    assert decide(_hyp(labels, claims), _report(results)).outcome == ABSTAIN

    claims = claims + [{"type": "instance_discriminates", "instance": "cex.gen.2"}]
    results = results + [_claim(3, "instance_discriminates", rung="E_cex")]
    assert decide(_hyp(labels, claims), _report(results)).outcome == ACCEPT


# ── discriminating repair (Sec. 7.4) ─────────────────────────────────────────

def test_a_repair_with_no_competitor_supports_only_a_candidate_cause():
    decision = decide(_hyp(["MISSING_OR_WEAKENED_PREDICATE"], (), REPAIR), _report((), _repair()))
    assert decision.outcome == ACCEPT and decision.downgraded
    assert decision.labels == (DOWNGRADED_LABEL,)


def test_a_repair_stated_as_a_claim_is_also_only_a_candidate_cause():
    # The same edit, stated as a repair_eliminates_divergence claim instead of
    # in the repair field, must not escape the Sec. 7.4 downgrade.
    claims = [{"type": "repair_eliminates_divergence",
               "student_predicate": "a > 1", "reference_predicate": "a >= 1"}]
    report = _report([_claim(0, "repair_eliminates_divergence", rung="E_exe")])
    decision = decide(_hyp(["MISSING_OR_WEAKENED_PREDICATE"], claims), report)
    assert decision.outcome == ACCEPT and decision.downgraded
    assert decision.labels == (DOWNGRADED_LABEL,)


def test_a_repair_that_beats_its_competitor_keeps_its_label():
    rival = (_hyp(["MISSING_JOIN_CONDITION"], (), REPAIR), _report((), _repair(FALSE)))
    decision = decide(_hyp(["MISSING_OR_WEAKENED_PREDICATE"], (), REPAIR),
                      _report((), _repair()), competitors=[rival])
    assert decision.outcome == ACCEPT and not decision.downgraded
    assert decision.labels == ("MISSING_OR_WEAKENED_PREDICATE",)


def test_two_repairs_that_both_work_discriminate_nothing():
    rival = (_hyp(["MISSING_JOIN_CONDITION"], (), REPAIR), _report((), _repair()))
    decision = decide(_hyp(["MISSING_OR_WEAKENED_PREDICATE"], (), REPAIR),
                      _report((), _repair()), competitors=[rival])
    assert decision.outcome == ABSTAIN


def test_a_boundary_diagnosis_needs_a_counterexample():
    hyp = _hyp(["Other-Predicate-Boundary"], (), REPAIR)
    assert decide(hyp, _report((), _repair(rung="E_exe"))).outcome == ABSTAIN
    accepted = decide(hyp, _report((), _repair(rung="E_cex")))
    assert accepted.outcome == ACCEPT
    # Already a residual label: there is nothing to downgrade it to.
    assert accepted.labels == ("Other-Predicate-Boundary",)


# ── the procedure ────────────────────────────────────────────────────────────

class _Verifier:
    """Replays prepared reports and records how it was called."""

    def __init__(self, first, probed=None):
        self.first, self.probed, self.calls = first, probed or {}, []

    def __call__(self, hypothesis, ctx, generate="if_needed"):
        self.calls.append((hypothesis.labels, generate))
        if generate == "always" and hypothesis.labels in self.probed:
            return self.probed[hypothesis.labels]
        return self.first[hypothesis.labels]


def test_a_rejected_hypothesis_is_never_probed():
    hyp = _hyp(["CORRELATION_ERROR"], CORR_CLAIMS)
    verifier = _Verifier({hyp.labels: _report([_claim(0, "uncorrelated_existential", FALSE),
                                               _claim(1, "instance_discriminates", rung="E_exe")])})
    [decision] = decide_all([hyp], None, verify_fn=verifier)
    assert decision.outcome == REJECT
    assert [g for _l, g in verifier.calls] == ["if_needed"]


def test_an_abstention_worth_probing_is_reverified_with_generation():
    hyp = _hyp(["Other-Predicate-Boundary"], (), REPAIR, confidence=0.8)
    verifier = _Verifier({hyp.labels: _report((), _repair(rung="E_exe"))},
                         {hyp.labels: _report((), _repair(rung="E_cex"))})
    [decision] = decide_all([hyp], None, verify_fn=verifier)
    assert decision.outcome == ACCEPT
    assert [g for _l, g in verifier.calls] == ["if_needed", "always"]


def test_a_low_confidence_abstention_is_not_worth_the_probe():
    # Confidence gates the *cost* of probing, never the outcome of a decision.
    hyp = _hyp(["Other-Predicate-Boundary"], (), REPAIR, confidence=0.1)
    verifier = _Verifier({hyp.labels: _report((), _repair(rung="E_exe"))},
                         {hyp.labels: _report((), _repair(rung="E_cex"))})
    [decision] = decide_all([hyp], None, verify_fn=verifier)
    assert decision.outcome == ABSTAIN
    assert [g for _l, g in verifier.calls] == ["if_needed"]


def test_candidates_are_ranked_by_confidence_for_triage():
    low = _hyp(["CORRELATION_ERROR"], CORR_CLAIMS, confidence=0.2)
    high = _hyp(["Other-Predicate-Boundary"], (), REPAIR, confidence=0.9)
    verifier = _Verifier({low.labels: _report(), high.labels: _report((), _repair(FALSE))})
    decisions = decide_all([low, high], None, verify_fn=verifier)
    assert [d.proposed for d in decisions] == [high.labels, low.labels]


# ── the hybrid output, Definition 4 and Theorem 1 ────────────────────────────

def test_deterministic_diagnoses_always_survive_into_the_hybrid_output():
    rejected = decide(_hyp(["CORRELATION_ERROR"], CORR_CLAIMS),
                      _report([_claim(0, "uncorrelated_existential", FALSE)]))
    accepted = decide(_hyp(["Other-Predicate-Boundary"], (), REPAIR),
                      _report((), _repair(rung="E_cex")))
    out = hybrid_output(["MISSING_WHERE", "HARDCODED_THRESHOLD"], [rejected, accepted])
    assert out[:2] == ("MISSING_OR_WEAKENED_PREDICATE", "AGGREGATE_THRESHOLD_ERROR")
    assert out[2:] == ("Other-Predicate-Boundary",)


def test_an_accepted_label_already_given_deterministically_is_not_repeated():
    accepted = decide(_hyp(["MISSING_OR_WEAKENED_PREDICATE"], (), REPAIR),
                      _report((), _repair()),
                      competitors=[(_hyp(["MISSING_JOIN_CONDITION"], (), REPAIR),
                                    _report((), _repair(FALSE)))])
    assert hybrid_output(["MISSING_WHERE"], [accepted]) == ("MISSING_OR_WEAKENED_PREDICATE",)
