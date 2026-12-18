"""Instances and counterexamples: where Stage 3 gets its execution evidence.

Two TCB claim types live here. "q_s and q_r produce different multisets on
D_i" is decided by execution; "D* is constraint-valid and q_s, q_r diverge on
it" adds constraint checking. Both must be sound, so the tests pin the cases
where a careless sandbox would assert something it never observed: a result
cut off at a row cap, a mutation that broke a key, a write that leaked into
the shipped database.
"""
import hashlib
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.instances import (                                    # noqa: E402
    Instance, Mutation, boundary_targets, duplicate_row_inserts, emptied_table_instances,
    generate_counterexample, observe,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN_DB = os.path.join(REPO, "database", "main.db")
MAIN = Instance("main", MAIN_DB)

WEAK_REF = "SELECT StuID FROM Students WHERE Age >= 22"
WEAK_STU = "SELECT StuID FROM Students WHERE Age > 22"


def _digest(path):
    with open(path, "rb") as handle:
        return hashlib.sha256(handle.read()).hexdigest()


# ── the sandbox ──────────────────────────────────────────────────────────────

def test_a_mutation_never_reaches_the_shipped_database():
    before = _digest(MAIN_DB)
    inst = Instance("x", MAIN_DB, (Mutation(
        "UPDATE Students SET Age = 22 WHERE StuID = 'S1'", "S1 aged 22"),))
    obs = observe(inst, WEAK_REF, WEAK_STU)
    assert obs.valid and obs.diverges is True
    assert _digest(MAIN_DB) == before


def test_identical_queries_do_not_diverge():
    obs = observe(MAIN, WEAK_REF, WEAK_REF)
    assert obs.valid and obs.diverges is False


def test_a_key_violation_makes_the_instance_invalid():
    inst = Instance("x", MAIN_DB, (Mutation(
        "UPDATE Students SET StuID = 'S2' WHERE StuID = 'S1'", "duplicate key"),))
    obs = observe(inst, WEAK_REF, WEAK_STU)
    assert obs.valid is False and obs.diverges is None


def test_a_dangling_foreign_key_makes_the_instance_invalid():
    inst = Instance("x", MAIN_DB, (Mutation(
        "DELETE FROM Students WHERE StuID = 'S1'", "orphan S1's enrolments"),))
    obs = observe(inst, WEAK_REF, WEAK_STU)
    assert obs.valid is False


def test_a_failing_query_is_unknown_not_divergent():
    obs = observe(MAIN, WEAK_REF, "SELECT nope FROM Students")
    assert obs.diverges is None and obs.error


def test_a_result_past_the_row_cap_is_unknown(monkeypatch):
    import backend.instances as instances
    monkeypatch.setattr(instances, "OBSERVATION_ROW_CAP", 3)
    obs = observe(MAIN, "SELECT * FROM Students", "SELECT * FROM Students")
    # Equal or not, a truncated pair of results proves nothing either way.
    assert obs.diverges is None


def test_a_runaway_query_is_interrupted_and_unknown(monkeypatch):
    import backend.instances as instances
    monkeypatch.setattr(instances, "QUERY_STEP_BUDGET", 50)
    heavy = "SELECT count(*) FROM Takes a, Takes b, Takes c, Takes d"
    obs = observe(MAIN, heavy, heavy)
    assert obs.diverges is None and "budget" in obs.error


def test_a_database_whose_foreign_keys_cannot_be_checked(tmp_path):
    # Some Spider databases declare a foreign key to a non-unique column, and
    # SQLite then refuses to run the check at all. The shipped instance is
    # still observable; a mutated one cannot be shown constraint-valid.
    import sqlite3
    path = str(tmp_path / "broken_fk.sqlite")
    conn = sqlite3.connect(path)
    conn.executescript("CREATE TABLE p(a INTEGER); CREATE TABLE c(x REFERENCES p(a));"
                       "INSERT INTO p VALUES (1); INSERT INTO c VALUES (1);")
    conn.commit()
    conn.close()
    query = "SELECT x FROM c"
    assert observe(Instance("main", path), query, query).valid
    mutated = Instance("x", path, (Mutation("UPDATE c SET x = 2", "x = 2"),))
    assert observe(mutated, query, query).valid is False


# ── counterexample generation ────────────────────────────────────────────────

def test_the_weakened_boundary_is_invisible_on_the_shipped_instance():
    # The F3b finding in miniature: nobody is aged exactly 22.
    assert observe(MAIN, WEAK_REF, WEAK_STU).diverges is False


def test_boundary_targets_come_from_both_queries():
    targets = boundary_targets(WEAK_REF, WEAK_STU, MAIN_DB)
    assert ("students", "age", 22) in targets


def test_a_constructed_boundary_instance_exposes_the_divergence():
    found = generate_counterexample(MAIN, WEAK_REF, WEAK_STU)
    assert found is not None
    instance, obs = found
    assert obs.valid and obs.diverges is True
    assert instance.id.startswith("cex.gen.")
    assert any("age" in m.sql.lower() and "22" in m.sql for m in instance.mutations)
    # Replaying the recorded mutations reproduces the observation.
    assert observe(instance, WEAK_REF, WEAK_STU).diverges is True


def test_no_counterexample_is_claimed_for_equivalent_queries():
    same = "SELECT StuID FROM Students WHERE NOT (Age < 22)"
    assert generate_counterexample(MAIN, WEAK_REF, same, budget=40) is None


def test_generation_respects_its_budget():
    calls = []
    generate_counterexample(MAIN, WEAK_REF, WEAK_REF, budget=5,
                            on_candidate=calls.append)
    assert len(calls) <= 5


# ── growing a group ──────────────────────────────────────────────────────────

GROUP_REF = "SELECT Orchestra_ID FROM performance GROUP BY Orchestra_ID HAVING COUNT(*) > 1"
NEVER_TRUE = "SELECT Orchestra_ID FROM performance GROUP BY Orchestra_ID HAVING COUNT(*) < 1"


def test_a_duplicated_row_grows_a_group_no_edit_could(singleton_groups_db):
    # Spider's orchestra case: both queries return nothing on the shipped data,
    # and only a second row in some group can tell them apart.
    base = Instance("main", singleton_groups_db)
    assert observe(base, GROUP_REF, NEVER_TRUE).diverges is False
    found = generate_counterexample(base, GROUP_REF, NEVER_TRUE)
    assert found is not None
    instance, obs = found
    assert obs.valid and obs.diverges is True
    assert "duplicated" in instance.mutations[-1].description


def _count(instance, table):
    sql = "SELECT COUNT(*) FROM %s" % table
    return list(observe(instance, sql, sql).comparison["matching_rows"][0].values())[0]


def test_a_duplicate_gets_a_fresh_text_key():
    [sql] = duplicate_row_inserts(MAIN_DB, "Students", 1)
    copy = Instance("x", MAIN_DB, (Mutation(sql, "row 1 of Students duplicated"),))
    assert observe(copy, WEAK_REF, WEAK_REF).valid
    assert _count(copy, "Students") == _count(MAIN, "Students") + 1


def test_a_duplicate_gets_a_fresh_integer_key(singleton_groups_db):
    base = Instance("main", singleton_groups_db)
    [sql] = duplicate_row_inserts(singleton_groups_db, "performance", 1)
    copy = Instance("x", singleton_groups_db, (Mutation(sql, "duplicated"),))
    assert _count(copy, "performance") == _count(base, "performance") + 1


def test_a_composite_key_duplicate_grows_a_group_and_keeps_foreign_keys(junction_db):
    # One copy per key column: keep the others, move that one to a value the
    # column already holds, so the copy joins an existing group.
    base = Instance("main", junction_db)
    inserts = duplicate_row_inserts(junction_db, "likes", 1)
    assert len(inserts) == 2
    for sql in inserts:
        copy = Instance("x", junction_db, (Mutation(sql, "duplicated"),))
        assert observe(copy, "SELECT 1", "SELECT 1").valid
        assert _count(copy, "likes") == _count(base, "likes") + 1


def test_a_group_on_a_junction_table_can_be_grown(junction_db):
    base = Instance("main", junction_db)
    ref = "SELECT student_id FROM likes GROUP BY student_id HAVING COUNT(*) >= 2"
    never = "SELECT student_id FROM likes GROUP BY student_id HAVING COUNT(*) < 1"
    assert observe(base, ref, never).diverges is False
    assert generate_counterexample(base, ref, never) is not None


# ── emptied extra tables ─────────────────────────────────────────────────────

EXTRA_REF = "SELECT DISTINCT country FROM singer WHERE age > 20"
EXTRA_STU = ("SELECT DISTINCT country FROM singer JOIN performance "
             "ON age > 20 WHERE age > 20")


def test_an_extra_table_is_emptied_after_the_tables_that_refer_to_it(extra_join_db):
    [instance] = emptied_table_instances(Instance("main", extra_join_db), EXTRA_REF, EXTRA_STU)
    assert [m.description for m in instance.mutations] == ["review emptied",
                                                           "performance emptied"]
    obs = observe(instance, EXTRA_REF, EXTRA_STU)
    assert obs.valid and obs.diverges


def test_no_table_is_emptied_when_both_queries_read_the_same_tables(extra_join_db):
    assert emptied_table_instances(Instance("main", extra_join_db), EXTRA_REF,
                                   "SELECT DISTINCT country FROM singer WHERE age >= 20") == []
