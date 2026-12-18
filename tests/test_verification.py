"""Stage 3: each claim is checked against facts, never against the model.

The property under test throughout is the one Theorem 2 rests on: a verifier
returns TRUE or FALSE only when the underlying fact settles it, and UNKNOWN
otherwise. A claim about a block that does not exist is FALSE, not UNKNOWN --
it contradicts the parse. A repair that cannot be observed to remove anything
is UNKNOWN, not TRUE.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.evidence import EvidenceBundle, EvidenceItem             # noqa: E402
from backend.hypothesis import CLAIM_TYPES, REPAIR_TYPES, parse_hypothesis  # noqa: E402
from backend.instances import Instance                                # noqa: E402
from backend.verification import (                                    # noqa: E402
    FALSE, REPAIRERS, TRUE, UNKNOWN, VERIFIERS, VerificationContext, verify,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN = Instance("main", os.path.join(REPO, "database", "main.db"))

CORRELATED = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
              "WHERE t.StuID = s.StuID AND t.CourseID = 'CS360')")
UNCORRELATED = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
                "WHERE t.CourseID = 'CS360')")
NOT_IN_REF = ("SELECT s.Name FROM Students s WHERE s.StuID IN "
              "(SELECT t.StuID FROM Takes t WHERE t.CourseID = 'CS360')")
WEAK_REF = "SELECT StuID FROM Students WHERE Age >= 22"
WEAK_STU = "SELECT StuID FROM Students WHERE Age > 22"
JOIN_REF = "SELECT count(*) FROM Students"
JOIN_STU = "SELECT count(*) FROM Students JOIN Takes ON Takes.StuID = Students.StuID"


def _hyp(claims, repair=None, label="Other-Test"):
    return parse_hypothesis({
        "labels": [label], "claims": claims, "evidence_ids": {label: ["x"]},
        "repair": repair, "confidence": 0.5, "recommendation": "accept",
    }, None)


def _ctx(reference, student, **kw):
    return VerificationContext(reference_sql=reference, student_sql=student,
                               instances=(MAIN,), **kw)


def _verdicts(report):
    return [c.verdict for c in report.claims]


# ── coverage of the registries ───────────────────────────────────────────────

def test_every_registered_claim_type_has_a_verifier():
    # A claim type with no verifier could only ever be UNKNOWN, so a model
    # citing it would be steered into abstention with no visible reason.
    assert set(VERIFIERS) == set(CLAIM_TYPES)


def test_every_registered_repair_type_can_be_applied():
    assert set(REPAIRERS) == set(REPAIR_TYPES)


# ── F3a: uncorrelated EXISTS ─────────────────────────────────────────────────

def test_uncorrelated_existential_is_verified_on_the_student_block():
    report = verify(_hyp([{"type": "uncorrelated_existential", "student_block": "S2"}]),
                    _ctx(CORRELATED, UNCORRELATED))
    assert _verdicts(report) == [TRUE]
    assert report.claims[0].rung == "E_str"


def test_uncorrelated_existential_is_false_on_a_correlated_block():
    report = verify(_hyp([{"type": "uncorrelated_existential", "student_block": "S2"}]),
                    _ctx(UNCORRELATED, CORRELATED))
    assert _verdicts(report) == [FALSE]


def test_binding_deficit_against_a_correlating_reference():
    claim = {"type": "binding_deficit", "student_block": "S2",
             "reference_block": "R2", "missing_outer_alias": "s"}
    assert _verdicts(verify(_hyp([claim]), _ctx(CORRELATED, UNCORRELATED))) == [TRUE]


def test_binding_deficit_is_false_when_the_reference_block_is_uncorrelated():
    # The Spider F3a situation: the reference is NOT IN / IN, so its block
    # binds nothing outside itself and a deficit "relative to it" is false.
    claim = {"type": "binding_deficit", "student_block": "S2",
             "reference_block": "R2", "missing_outer_alias": "s"}
    assert _verdicts(verify(_hyp([claim]), _ctx(NOT_IN_REF, UNCORRELATED))) == [FALSE]


def test_a_claim_about_a_block_that_does_not_exist_is_false():
    report = verify(_hyp([{"type": "uncorrelated_existential", "student_block": "S7"}]),
                    _ctx(CORRELATED, UNCORRELATED))
    assert _verdicts(report) == [FALSE]
    assert report.conflicts


def test_the_correlation_repair_removes_the_divergence():
    repair = {"type": "add_correlation", "target_block": "S2",
              "candidate_predicate": "t.StuID = s.StuID"}
    report = verify(_hyp([], repair), _ctx(CORRELATED, UNCORRELATED))
    assert report.repair.verdict == TRUE
    assert "t.StuID = s.StuID" in report.repair.repaired_sql


def test_a_repair_that_edits_more_than_one_predicate_is_not_local():
    repair = {"type": "add_correlation", "target_block": "S2",
              "candidate_predicate": "t.StuID = s.StuID AND 1 = 1"}
    report = verify(_hyp([], repair), _ctx(CORRELATED, UNCORRELATED))
    assert report.repair.verdict == FALSE and not report.repair.local


def test_a_repair_that_leaves_the_divergence_is_false():
    repair = {"type": "add_correlation", "target_block": "S2",
              "candidate_predicate": "t.CourseID = s.StuID"}
    report = verify(_hyp([], repair), _ctx(CORRELATED, UNCORRELATED))
    assert report.repair.verdict == FALSE


# ── F3b: weakened predicate, invisible on the shipped instance ──────────────

def test_a_counterexample_is_generated_when_no_instance_diverges():
    report = verify(_hyp([]), _ctx(WEAK_REF, WEAK_STU))
    assert report.counterexamples
    assert report.counterexamples[0].id.startswith("cex.gen.")


def test_the_boundary_repair_is_verified_on_the_generated_instance():
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": "Age>22", "candidate_predicate": "Age >= 22"}
    report = verify(_hyp([], repair), _ctx(WEAK_REF, WEAK_STU))
    assert report.repair.verdict == TRUE
    assert report.repair.rung == "E_cex"


def test_without_generation_the_same_repair_cannot_be_observed():
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": "Age > 22", "candidate_predicate": "Age >= 22"}
    report = verify(_hyp([], repair), _ctx(WEAK_REF, WEAK_STU), generate="never")
    assert report.repair.verdict == UNKNOWN


def test_a_predicate_fragment_is_not_a_local_edit():
    stu = "SELECT StuID FROM Takes GROUP BY StuID HAVING count(*) >= 1"
    ref = "SELECT StuID FROM Takes GROUP BY StuID HAVING count(*) > 1"
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": ") >= 1", "candidate_predicate": ") > 1"}
    report = verify(_hyp([], repair), _ctx(ref, stu))
    assert report.repair.verdict == FALSE and not report.repair.local


def test_a_predicate_the_student_never_wrote_cannot_be_replaced():
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": "Age > 99", "candidate_predicate": "Age >= 22"}
    assert verify(_hyp([], repair), _ctx(WEAK_REF, WEAK_STU)).repair.verdict == FALSE


def test_instance_discrimination_on_the_shipped_instance():
    claim = {"type": "instance_discriminates", "instance": "main"}
    assert _verdicts(verify(_hyp([claim]), _ctx(WEAK_REF, WEAK_STU))) == [FALSE]
    assert _verdicts(verify(_hyp([claim]), _ctx(CORRELATED, UNCORRELATED))) == [TRUE]


def test_an_instance_nobody_built_discriminates_nothing():
    claim = {"type": "instance_discriminates", "instance": "cex.gen.999"}
    assert _verdicts(verify(_hyp([claim]), _ctx(WEAK_REF, WEAK_STU))) == [FALSE]


# ── F3c: extraneous join ─────────────────────────────────────────────────────

def test_extraneous_join_is_verified_against_the_reference():
    ok = {"type": "extraneous_join", "student_block": "S1", "table": "Takes"}
    wrong = {"type": "extraneous_join", "student_block": "S1", "table": "Students"}
    report = verify(_hyp([ok, wrong]), _ctx(JOIN_REF, JOIN_STU))
    assert _verdicts(report) == [TRUE, FALSE]


def test_extraneous_join_is_judged_against_the_corresponding_reference_block():
    # The reference uses Takes only inside its subquery; the student's outer
    # block joins it as well, and that join is the extraneous one.
    ref = ("SELECT s.Name FROM Students s WHERE s.StuID NOT IN "
           "(SELECT t.StuID FROM Takes t)")
    stu = ("SELECT s.Name FROM Students s JOIN Takes k ON k.StuID = s.StuID "
           "WHERE s.StuID NOT IN (SELECT t.StuID FROM Takes t)")
    claim = {"type": "extraneous_join", "student_block": "S1", "table": "Takes"}
    assert _verdicts(verify(_hyp([claim]), _ctx(ref, stu))) == [TRUE]


def test_a_repair_that_only_agrees_on_the_shipped_instance_is_refuted():
    # Age = 21 matches Age >= 21 on the shipped data (nobody is older), so
    # removing the observed divergence is not enough: a constructed instance
    # with an older student shows the repair is still wrong.
    ref, stu = ("SELECT StuID FROM Students WHERE Age >= 21",
                "SELECT StuID FROM Students WHERE Age > 21")
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": "Age > 21", "candidate_predicate": "Age = 21"}
    report = verify(_hyp([], repair), _ctx(ref, stu))
    assert report.repair.verdict == FALSE and report.repair.rung == "E_cex"


def test_removing_the_extraneous_join_repairs_the_query():
    repair = {"type": "remove_join", "target_block": "S1", "table": "Takes"}
    report = verify(_hyp([], repair), _ctx(JOIN_REF, JOIN_STU))
    assert report.repair.verdict == TRUE
    assert "Takes" not in report.repair.repaired_sql


SINGER_REF = "SELECT DISTINCT country FROM singer WHERE age > 20"
SINGER_STU = ("SELECT DISTINCT country FROM singer JOIN performance "
              "ON performance.singer_id = singer.id WHERE age > 20")


def _singer_ctx(db):
    return VerificationContext(reference_sql=SINGER_REF, student_sql=SINGER_STU,
                               instances=(Instance("main", db),))


def test_a_repair_that_keeps_the_extra_table_as_a_cross_join_is_refuted(extra_join_db):
    # Swapping the extra table's join condition for one copied from WHERE
    # leaves the table cross-joined. Every row is repeated equally, which
    # DISTINCT hides, so the repair agrees with the reference until the extra
    # table is empty. Seen 8 times in the amendment-2 Llama run.
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": "performance.singer_id = singer.id",
              "candidate_predicate": "age > 20"}
    report = verify(_hyp([], repair), _singer_ctx(extra_join_db))
    assert report.repair.verdict == FALSE and report.repair.rung == "E_cex"
    assert "performance emptied" in report.repair.reason


def test_removing_the_extra_table_survives_the_emptied_table_check(extra_join_db):
    repair = {"type": "remove_join", "target_block": "S1", "table": "performance"}
    assert verify(_hyp([], repair), _singer_ctx(extra_join_db)).repair.verdict == TRUE


# ── the remaining claim types ────────────────────────────────────────────────

def test_grouping_clause_presence_is_read_from_the_parse():
    claims = [{"type": "grouping_clause_present", "block": "S1", "present": True},
              {"type": "grouping_clause_present", "block": "S1", "present": False}]
    report = verify(_hyp(claims), _ctx("SELECT 1", "SELECT StuID FROM Takes GROUP BY StuID"))
    assert _verdicts(report) == [TRUE, FALSE]


def test_join_type_difference():
    ref = "SELECT * FROM Students s LEFT JOIN Takes t ON s.StuID = t.StuID"
    stu = "SELECT * FROM Students s JOIN Takes t ON s.StuID = t.StuID"
    ok = {"type": "join_type_difference", "student_join": "INNER JOIN",
          "reference_join": "LEFT JOIN"}
    wrong = {"type": "join_type_difference", "student_join": "LEFT",
             "reference_join": "INNER"}
    assert _verdicts(verify(_hyp([ok, wrong]), _ctx(ref, stu))) == [TRUE, FALSE]


def test_universal_coverage_needs_a_task_annotation():
    claim = {"type": "task_expresses_universal_coverage", "source": "question"}
    assert _verdicts(verify(_hyp([claim]), _ctx(CORRELATED, UNCORRELATED))) == [UNKNOWN]
    annotated = _ctx(CORRELATED, UNCORRELATED, task_intent="UNIVERSAL_COVERAGE")
    assert _verdicts(verify(_hyp([claim]), annotated)) == [TRUE]


def test_divisor_element_is_read_from_the_provenance_witness():
    bundle = EvidenceBundle(task={}, E_prov=[EvidenceItem(
        "prov.divergence.0", "tuple_witness",
        {"student": "S2", "name": "Bob", "missing_courses": ["DB201"]})])
    ctx = _ctx(CORRELATED, UNCORRELATED, bundle=bundle)
    claims = [{"type": "divisor_element_missing", "tuple": "S2", "missing_element": "DB201"},
              {"type": "divisor_element_missing", "tuple": "S2", "missing_element": "DB101"},
              {"type": "divisor_element_missing", "tuple": "S9", "missing_element": "DB201"}]
    assert _verdicts(verify(_hyp(claims), ctx)) == [TRUE, FALSE, UNKNOWN]
    assert verify(_hyp(claims[:1]), ctx).claims[0].rung == "E_prov"


# ── agreement with an empty reference is not evidence ───────────────────────

GROUP_REF = "SELECT Orchestra_ID FROM performance GROUP BY Orchestra_ID HAVING COUNT(*) > 1"
GROUP_STU = "SELECT Orchestra_ID FROM performance GROUP BY Orchestra_ID HAVING COUNT(*) >= 1"


def _group_repair(db, candidate, reference=GROUP_REF, student=GROUP_STU,
                  student_predicate="COUNT(*) >= 1"):
    repair = {"type": "replace_predicate", "target_block": "S1",
              "student_predicate": student_predicate, "candidate_predicate": candidate}
    ctx = VerificationContext(reference_sql=reference, student_sql=student,
                              instances=(Instance("main", db),))
    return verify(_hyp([], repair), ctx).repair


def test_a_repair_that_never_returns_rows_is_refuted(singleton_groups_db):
    # Spider's orchestra case: `< 1` agrees with `> 1` on the shipped data only
    # because the reference is empty there too.
    assert _group_repair(singleton_groups_db, "COUNT(*) < 1").verdict == FALSE


def test_the_right_repair_survives_once_the_reference_returns_rows(singleton_groups_db):
    assert _group_repair(singleton_groups_db, "COUNT(*) > 1").verdict == TRUE


def test_a_repair_is_withheld_when_the_reference_can_never_return_rows(singleton_groups_db):
    # Agreeing with a reference that is empty on every instance shows nothing,
    # and here no constructed instance can make it return a row.
    result = _group_repair(singleton_groups_db, "1 = 2",
                           reference="SELECT Name FROM orchestra WHERE 1 = 0",
                           student="SELECT Name FROM orchestra WHERE 1 = 1",
                           student_predicate="1 = 1")
    assert result.verdict == UNKNOWN
    assert "no rows" in result.reason


def test_the_report_is_serialisable_for_the_audit_record():
    repair = {"type": "remove_join", "target_block": "S1", "table": "Takes"}
    report = verify(_hyp([{"type": "extraneous_join", "student_block": "S1",
                           "table": "Takes"}], repair), _ctx(JOIN_REF, JOIN_STU))
    json.dumps(report.to_dict())
