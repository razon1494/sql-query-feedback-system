"""Query blocks and their bindings: the structural facts Stage 3 verifies.

A binding claim ("block S2 has no reference to outer alias s") is in the
trusted computing base, so it is decided twice: once over the text, with the
schema to resolve unqualified columns, and once by SQLite's own binder, by
compiling the block on its own. The tests that matter most are the ones where
the two must agree before anything is asserted.
"""
import os
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.sql_blocks import (                                   # noqa: E402
    BlockError, engine_free_references, find_block, free_aliases,
    schema_of, split_blocks,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN_DB = os.path.join(REPO, "database", "main.db")

DIVISION = ("SELECT s.StuID FROM Students s WHERE NOT EXISTS ("
            "SELECT 1 FROM Courses c WHERE c.\"Group\" = 'DB' AND NOT EXISTS ("
            "SELECT 1 FROM Takes t WHERE t.StuID = s.StuID "
            "AND t.CourseID = c.CourseID))")
UNCORRELATED = ("SELECT s.Name FROM Students s WHERE EXISTS "
                "(SELECT 1 FROM Takes t WHERE t.CourseID = 'CS360')")


@pytest.fixture(scope="module")
def conn():
    connection = sqlite3.connect(MAIN_DB)
    yield connection
    connection.close()


@pytest.fixture(scope="module")
def schema(conn):
    return schema_of(conn)


# ── splitting ───────────────────────────────────────────────────────────────

def test_blocks_are_numbered_in_textual_preorder():
    blocks = split_blocks(DIVISION, "S")
    assert [b.id for b in blocks] == ["S1", "S2", "S3"]
    assert [b.parent for b in blocks] == [None, "S1", "S2"]


def test_each_block_knows_what_it_is_the_operand_of():
    blocks = split_blocks(DIVISION, "R")
    assert [b.context for b in blocks] == ["ROOT", "NOT EXISTS", "NOT EXISTS"]
    sql = ("SELECT name FROM stadium WHERE stadium_id IN (SELECT stadium_id "
           "FROM concert) AND capacity > (SELECT avg(capacity) FROM stadium)")
    assert [b.context for b in split_blocks(sql, "S")] == ["ROOT", "IN", "SCALAR"]


def test_a_derived_table_is_a_block_in_from_context():
    sql = "SELECT x.n FROM (SELECT count(*) AS n FROM Takes) AS x"
    blocks = split_blocks(sql, "S")
    assert blocks[1].context == "FROM"
    assert ("x", "S2") in blocks[0].tables


def test_parentheses_inside_string_literals_do_not_open_blocks():
    sql = "SELECT Name FROM Students WHERE Name = '(SELECT 1)'"
    assert len(split_blocks(sql, "S")) == 1


def test_own_text_masks_nested_blocks():
    s1 = split_blocks(DIVISION, "S")[0]
    assert "Courses" not in s1.own_text
    assert "Students" in s1.own_text


def test_an_unbalanced_query_is_refused_rather_than_guessed():
    with pytest.raises(BlockError):
        split_blocks("SELECT 1 FROM t WHERE x IN (SELECT y FROM u", "S")


def test_find_block_returns_none_for_an_unknown_id():
    blocks = split_blocks(DIVISION, "S")
    assert find_block(blocks, "S2").context == "NOT EXISTS"
    assert find_block(blocks, "S9") is None


# ── tables, aliases, joins ──────────────────────────────────────────────────

def test_aliases_with_and_without_as_and_bare_tables():
    sql = ("SELECT * FROM Students AS s JOIN Takes t ON s.StuID = t.StuID, "
           "Courses")
    s1 = split_blocks(sql, "S")[0]
    assert s1.tables == (("s", "students"), ("t", "takes"),
                         ("courses", "courses"))


def test_join_kinds_are_normalised():
    sql = ("SELECT * FROM a LEFT OUTER JOIN b ON a.x = b.x JOIN c ON b.y = c.y "
           "INNER JOIN d ON c.z = d.z")
    assert split_blocks(sql, "S")[0].joins == ("LEFT", "INNER", "INNER")


def test_group_by_presence_is_per_block():
    sql = ("SELECT StuID FROM Takes GROUP BY StuID HAVING count(*) > "
           "(SELECT count(*) FROM Courses)")
    blocks = split_blocks(sql, "S")
    assert blocks[0].has_group_by and not blocks[1].has_group_by


# ── free references: the text procedure ─────────────────────────────────────

def test_division_inner_block_is_bound_to_both_outer_aliases(schema):
    blocks = split_blocks(DIVISION, "R")
    assert free_aliases(blocks, "R3", schema) == {"s", "c"}
    # R2's subtree reaches out to s through R3, but c is its own.
    assert free_aliases(blocks, "R2", schema) == {"s"}
    assert free_aliases(blocks, "R1", schema) == set()


def test_uncorrelated_exists_has_no_free_alias(schema):
    assert free_aliases(split_blocks(UNCORRELATED, "S"), "S2", schema) == set()


def test_unqualified_outer_column_resolves_through_the_schema(schema):
    # Name exists only in Students, so inside the Takes block it can only be
    # the outer one: SQL resolves a bare column at the nearest scope having it.
    sql = ("SELECT StuID FROM Students WHERE EXISTS "
           "(SELECT 1 FROM Takes WHERE Takes.StuID = Students.StuID "
           "AND Name <> '')")
    assert free_aliases(split_blocks(sql, "S"), "S2", schema) == {"students"}


def test_unqualified_column_found_locally_is_local(schema):
    # StuID is a column of Takes, so the bare StuID binds locally even though
    # Students also has one. This is exactly the classic uncorrelated bug.
    sql = ("SELECT Name FROM Students WHERE EXISTS "
           "(SELECT 1 FROM Takes WHERE StuID = StuID)")
    assert free_aliases(split_blocks(sql, "S"), "S2", schema) == set()


def test_unknown_table_makes_the_text_procedure_undecided():
    sql = ("SELECT a FROM nowhere n WHERE EXISTS "
           "(SELECT 1 FROM elsewhere e WHERE zcol = 1)")
    assert free_aliases(split_blocks(sql, "S"), "S2", {}) is None


# ── free references: the engine procedure ───────────────────────────────────

def test_engine_sees_correlation_the_text_sees(conn):
    blocks = split_blocks(DIVISION, "R")
    assert engine_free_references(conn, blocks, "R3") is True
    assert engine_free_references(conn, blocks, "R1") is False


def test_engine_sees_no_correlation_in_uncorrelated_exists(conn):
    blocks = split_blocks(UNCORRELATED, "S")
    assert engine_free_references(conn, blocks, "S2") is False


def test_engine_is_undecided_when_the_block_fails_for_another_reason(conn):
    sql = ("SELECT s.Name FROM Students s WHERE EXISTS "
           "(SELECT 1 FROM NoSuchTable WHERE 1 = 1)")
    assert engine_free_references(conn, split_blocks(sql, "S"), "S2") is None
