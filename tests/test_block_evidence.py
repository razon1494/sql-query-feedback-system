"""Block ids in the evidence bundle.

Repairs and several claims name a query block (`target_block`, `student_block`,
`reference_block`, `block`). The verifier resolves those names against
`split_blocks` with prefix S for the student query and R for the reference.
The pilot of 2026-12-11 showed that a model never told those ids writes a
clause name or the whole query instead, and every such repair is refused.
These tests pin that the ids are shown, that they are the verifier's ids, and
that the prompt says what the block fields take.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.evidence import MAX_ITEMS_PER_CHANNEL, build_bundle   # noqa: E402
from backend.generation import build_prompt                        # noqa: E402
from backend.sql_blocks import split_blocks                        # noqa: E402

REFERENCE = ("SELECT name FROM stadium WHERE stadium_id NOT IN "
             "(SELECT stadium_id FROM concert)")
STUDENT = ("SELECT name FROM stadium WHERE NOT EXISTS "
           "(SELECT stadium_id FROM concert WHERE year > 2013)")


def _bundle(student=STUDENT, reference=REFERENCE, parsing=None):
    return build_bundle({"id": "t", "question": "q", "base_query": reference},
                        student, parsing or {}, {}, {}, {}, [])


def _blocks_item(bundle, side):
    return bundle.resolve("str.blocks.%s" % side)


def test_both_queries_are_listed_block_by_block_with_the_verifiers_ids():
    bundle = _bundle()

    student = _blocks_item(bundle, "student").content["blocks"]
    reference = _blocks_item(bundle, "reference").content["blocks"]

    assert [b["id"] for b in student] == [b.id for b in split_blocks(STUDENT, "S")]
    assert [b["id"] for b in reference] == [b.id for b in split_blocks(REFERENCE, "R")]
    assert [b["id"] for b in student] == ["S1", "S2"]


def test_a_block_shows_its_parent_its_context_and_its_own_text():
    student = _blocks_item(_bundle(), "student").content["blocks"]

    outer, inner = student
    assert outer["parent"] is None and outer["context"] == "ROOT"
    assert inner["parent"] == "S1" and inner["context"] == "NOT EXISTS"
    assert inner["text"] == "SELECT stadium_id FROM concert WHERE year > 2013"


def test_a_nested_block_appears_in_its_parent_by_id_not_by_an_internal_marker():
    outer = _blocks_item(_bundle(), "student").content["blocks"][0]

    assert "(S2)" in outer["text"]
    assert "__BLK" not in outer["text"]


def test_block_listings_survive_the_per_channel_cap():
    diffs = [{"path": "where", "type": "changed", "base": i, "student": i + 1}
             for i in range(MAX_ITEMS_PER_CHANNEL + 10)]
    bundle = _bundle(parsing={"diffs": diffs})

    shown, omitted = bundle.shown_items("E_str")

    assert omitted > 0
    assert {"str.blocks.student", "str.blocks.reference"} <= {i.id for i in shown}


def test_a_query_that_cannot_be_split_gets_no_listing_and_does_not_raise():
    bundle = _bundle(student="SELECT name FROM stadium WHERE (year > 2013")

    assert _blocks_item(bundle, "student") is None
    assert _blocks_item(bundle, "reference") is not None


def test_the_prompt_says_block_fields_take_a_listed_block_id():
    prompt = build_prompt(_bundle(), "residual")

    assert "str.blocks.student" in prompt and "str.blocks.reference" in prompt
    assert "S1" in prompt and "R1" in prompt
    assert "never a clause name" in prompt


# ── outer references (amendment 3) ───────────────────────────────────────────

SINGER_REF = "SELECT country FROM singer WHERE id NOT IN (SELECT singer_id FROM performance)"
UNCORRELATED = "SELECT country FROM singer WHERE NOT EXISTS (SELECT singer_id FROM performance)"
CORRELATED = ("SELECT country FROM singer WHERE NOT EXISTS "
              "(SELECT 1 FROM performance WHERE performance.singer_id = singer.id)")


def _singer_blocks(db, student, side="student"):
    bundle = build_bundle({"id": "t", "question": "q", "base_query": SINGER_REF},
                          student, {}, {}, {}, {}, [], db_path=db)
    return _blocks_item(bundle, side).content["blocks"]


def test_a_subquery_lists_the_outer_names_it_refers_to(extra_join_db):
    # The amendment-2 run's binding evidence showed only NOT_EXISTS, never
    # whether the subquery looks at the outer row -- the fact F3a turns on.
    outer, inner = _singer_blocks(extra_join_db, CORRELATED)
    assert inner["outer_references"] == ["singer"]
    assert "outer_references" not in outer


def test_an_uncorrelated_subquery_lists_none(extra_join_db):
    _outer, inner = _singer_blocks(extra_join_db, UNCORRELATED)
    assert inner["outer_references"] == []
    _r1, r2 = _singer_blocks(extra_join_db, UNCORRELATED, side="reference")
    assert r2["outer_references"] == []


def test_without_a_database_outer_references_are_not_claimed():
    _outer, inner = _blocks_item(_bundle(), "student").content["blocks"]
    assert "outer_references" not in inner


def test_the_evidence_and_the_verifier_agree_on_correlation(extra_join_db):
    from backend.hypothesis import parse_hypothesis
    from backend.instances import Instance
    from backend.verification import FALSE, TRUE, VerificationContext, verify
    claim = {"type": "uncorrelated_existential", "student_block": "S2"}
    hyp = parse_hypothesis({"labels": ["CORRELATION_ERROR"], "claims": [claim],
                            "evidence_ids": {"CORRELATION_ERROR": ["x"]}, "repair": None,
                            "confidence": 0.5, "recommendation": "accept"}, None)
    for student, expected in ((UNCORRELATED, TRUE), (CORRELATED, FALSE)):
        shown = _singer_blocks(extra_join_db, student)[1]["outer_references"]
        ctx = VerificationContext(SINGER_REF, student, (Instance("main", extra_join_db),))
        assert verify(hyp, ctx, generate="never").claims[0].verdict == expected
        assert (shown == []) == (expected == TRUE)
