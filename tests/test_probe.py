"""Phase 4: the probe runner.

A probe run is days of model time and, for the proprietary arm, real money, so
the properties pinned here are the ones whose failure would waste a run or
quietly corrupt its numbers:

* every case is recorded with everything an auditor needs -- each attempt's
  prompt and response, the decision, the audit record -- not just the outcome;
* a run can be interrupted and resumed without redoing finished cases, and a
  call that failed in transit is retried rather than counted as an outcome;
* records from different policies or prompts are never mixed in one file;
* a policy frozen against a different prompt than the code builds is refused
  before the first call, not discovered when the numbers look odd;
* case ids are stable, and the 90 adjudicated items carry the item ids on the
  raters' sheets, so the run can be scored against them later.
"""
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.generation import GenerationError, StubModel           # noqa: E402
from backend.model_policy import (                                 # noqa: E402
    parse_policy, prompt_fingerprint, schema_fingerprint,
)
from backend.probe import (                                        # noqa: E402
    ProbeError, case_bundle, load_cases, read_run, run_probe, select, summarize,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN_DB = os.path.join(REPO, "database", "main.db")

CORRELATED = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
              "WHERE t.StuID = s.StuID AND t.CourseID = 'CS360')")
UNCORRELATED = ("SELECT s.Name FROM Students s WHERE EXISTS (SELECT 1 FROM Takes t "
                "WHERE t.CourseID = 'CS360')")
WEAK_REF = "SELECT StuID FROM Students WHERE Age >= 22"
WEAK_STU = "SELECT StuID FROM Students WHERE Age > 22"
JOIN_REF = "SELECT count(*) FROM Students"
JOIN_STU = "SELECT count(*) FROM Students JOIN Takes ON Takes.StuID = Students.StuID"

ACCEPTABLE = json.dumps({
    "labels": ["CORRELATION_ERROR"],
    "claims": [{"type": "uncorrelated_existential", "student_block": "S2"},
               {"type": "instance_discriminates", "instance": "main"}],
    "evidence_ids": {"CORRELATION_ERROR": ["exe.comparison.main"]},
    "confidence": 0.9, "recommendation": "accept",
    "hint_plan": [{"text": "x", "supported_by": [0]}],
})
ABSTAIN = json.dumps({"labels": [], "claims": [], "evidence_ids": {},
                      "confidence": 0.1, "recommendation": "abstain"})
QUIET = {"log": lambda *_: None}


def _entry(family, gold, wrong, outcome="RESIDUAL"):
    return {"family": family, "db_id": "university", "sqlite_path": MAIN_DB,
            "edge_db_paths": [], "gold_sql": gold, "wrong_sql": wrong,
            "question": "q", "problem_type": "SUBQUERY", "outcome": outcome,
            "split": "university", "operator": "op"}


@pytest.fixture
def corpus(tmp_path):
    entries = [_entry("F3a", CORRELATED, UNCORRELATED),
               _entry("F3c", JOIN_REF, JOIN_STU),
               _entry("F3b", WEAK_REF, WEAK_STU, outcome="LATENT")]
    corpus_path, sample_path = tmp_path / "corpus.json", tmp_path / "sample.json"
    corpus_path.write_text(json.dumps(entries))
    sample_path.write_text(json.dumps([entries[1]]))
    return load_cases(str(corpus_path), str(sample_path))


def _policy(**overrides):
    raw = {"name": "test", "provider": "ollama", "model": "stub",
           "decoding": {"temperature": 0, "seed": 1, "num_ctx": 8, "num_predict": 4},
           "max_attempts": 2, "prompt_fingerprint": prompt_fingerprint(),
           "schema_fingerprint": schema_fingerprint()}
    raw.update(overrides)
    return parse_policy(raw)


class FlakyModel:
    """Fails in transit on the first call, then replays."""

    def __init__(self, responses):
        self.inner, self.failed = StubModel(responses), False

    def complete(self, prompt):
        if not self.failed:
            self.failed = True
            raise GenerationError("model call failed: connection reset")
        return self.inner.complete(prompt)


# ── the corpus ───────────────────────────────────────────────────────────────

def test_only_residual_cases_are_loaded(corpus):
    cases, _ = corpus
    assert [c.family for c in cases] == ["F3a", "F3c"]


def test_case_ids_are_stable_and_adjudicated_items_carry_sheet_ids(corpus, tmp_path):
    cases, digest = corpus
    again, digest_again = load_cases(str(tmp_path / "corpus.json"), str(tmp_path / "sample.json"))
    assert [c.case_id for c in cases] == [c.case_id for c in again]
    assert digest == digest_again
    assert len({c.case_id for c in cases}) == 2
    assert [c.item_id for c in cases] == [None, "A001"]


def test_selection_by_family_per_family_and_adjudicated(corpus):
    cases, _ = corpus
    assert [c.family for c in select(cases, families=["F3c"])] == ["F3c"]
    assert [c.item_id for c in select(cases, adjudicated_only=True)] == ["A001"]
    assert len(select(cases, per_family=1)) == 2
    assert len(select(cases, limit=1)) == 1


def test_the_bundle_uses_the_cases_own_database_and_the_residual_gate(corpus):
    cases, _ = corpus
    bundle, reason, instances = case_bundle(cases[0].entry)
    assert reason == "residual"
    assert [i.id for i in instances] == ["main"]
    assert "exe.comparison.main" in {i.id for i in bundle.all_items()}


# ── a run ────────────────────────────────────────────────────────────────────

def test_a_run_records_everything_an_auditor_needs(corpus, tmp_path):
    cases, digest = corpus
    out = str(tmp_path / "run.jsonl")
    run_probe(cases[:1], _policy(), StubModel([ACCEPTABLE]), out,
              corpus_sha256=digest, **QUIET)
    header, records = read_run(out)
    assert header["policy_fingerprint"] == _policy().fingerprint()
    assert header["prompt_fingerprint"] == prompt_fingerprint()
    record = records[cases[0].case_id]
    assert record["status"] == "decided"
    assert record["outcome"] == "ACCEPT"
    assert record["released_labels"] == ["CORRELATION_ERROR"]
    assert len(record["attempts"]) == 1 and record["attempts"][0]["prompt"]
    assert record["audit"]["A"]["outcome"] == "ACCEPT"
    assert set(record["feedback"]) == {"1", "2", "3", "4"}


def test_a_declared_abstention_is_an_outcome_not_a_decision(corpus, tmp_path):
    cases, digest = corpus
    out = str(tmp_path / "run.jsonl")
    run_probe(cases[:1], _policy(), StubModel([ABSTAIN]), out,
              corpus_sha256=digest, **QUIET)
    record = read_run(out)[1][cases[0].case_id]
    assert record["status"] == "model_abstained"
    assert record["outcome"] is None and record["released_labels"] == []


def test_a_failed_call_is_retried_on_resume_and_finished_cases_are_not(corpus, tmp_path):
    cases, digest = corpus
    out = str(tmp_path / "run.jsonl")
    run_probe(cases, _policy(), FlakyModel([ABSTAIN]), out, corpus_sha256=digest, **QUIET)
    records = read_run(out)[1]
    assert [records[c.case_id]["status"] for c in cases] == ["error", "model_abstained"]

    resumed = StubModel([ABSTAIN])
    run_probe(cases, _policy(), resumed, out, corpus_sha256=digest, **QUIET)
    assert len(resumed.prompts) == 1            # only the failed case was re-run
    records = read_run(out)[1]
    assert [records[c.case_id]["status"] for c in cases] == ["model_abstained"] * 2


def test_a_run_file_never_mixes_policies(corpus, tmp_path):
    cases, digest = corpus
    out = str(tmp_path / "run.jsonl")
    run_probe(cases[:1], _policy(), StubModel([ABSTAIN]), out, corpus_sha256=digest, **QUIET)
    with pytest.raises(ProbeError, match="policy_fingerprint"):
        run_probe(cases, _policy(max_attempts=3), StubModel([ABSTAIN]), out,
                  corpus_sha256=digest, **QUIET)


def test_a_policy_frozen_against_another_prompt_is_refused(corpus, tmp_path):
    cases, digest = corpus
    model = StubModel([ABSTAIN])
    with pytest.raises(ProbeError, match="prompt"):
        run_probe(cases, _policy(prompt_fingerprint="0" * 64), model,
                  str(tmp_path / "run.jsonl"), corpus_sha256=digest, **QUIET)
    assert model.prompts == []


def test_the_summary_counts_outcomes_per_family(corpus, tmp_path):
    cases, digest = corpus
    out = str(tmp_path / "run.jsonl")
    run_probe(cases, _policy(), StubModel([ACCEPTABLE, ABSTAIN]), out,
              corpus_sha256=digest, **QUIET)
    table = summarize(read_run(out)[1].values())
    assert table["F3a"]["ACCEPT"] == 1 and table["F3a"]["n"] == 1
    assert table["F3c"]["model_abstained"] == 1
    assert table["all"]["n"] == 2


# ── re-deciding stored answers under the current rules ───────────────────────

def test_redeciding_rechecks_stored_answers_without_calling_any_model(corpus, tmp_path, monkeypatch):
    import backend.probe as probe
    cases, digest = corpus
    src, dst = str(tmp_path / "run.jsonl"), str(tmp_path / "redecided.jsonl")
    run_probe(cases, _policy(), StubModel([ACCEPTABLE, ABSTAIN]), src,
              corpus_sha256=digest, **QUIET)
    calls = []
    real = probe.decide_all
    monkeypatch.setattr(probe, "decide_all", lambda *a, **k: calls.append(1) or real(*a, **k))

    probe.redecide(cases, src, dst, **QUIET)

    header, records = read_run(dst)
    old_header, old = read_run(src)
    assert header["redecided_from"] == src and header["source_git"] == old_header["git"]
    for key in probe.HEADER_KEYS:
        assert header[key] == old_header[key]
    assert len(calls) == 1                     # only the decided case is re-checked
    decided, abstained = records[cases[0].case_id], records[cases[1].case_id]
    assert decided["outcome"] == "ACCEPT" and decided["redecided"] is True
    assert decided["attempts"] == old[cases[0].case_id]["attempts"]
    assert abstained == old[cases[1].case_id]


def test_redeciding_never_writes_into_an_existing_file(corpus, tmp_path):
    from backend.probe import redecide
    cases, digest = corpus
    src = str(tmp_path / "run.jsonl")
    run_probe(cases[:1], _policy(), StubModel([ABSTAIN]), src, corpus_sha256=digest, **QUIET)
    with pytest.raises(ProbeError, match="exists"):
        redecide(cases, src, src, **QUIET)


def test_a_stored_answer_that_no_longer_parses_is_an_error_not_a_silent_skip(corpus, tmp_path):
    from backend.probe import redecide
    cases, digest = corpus
    src, dst = str(tmp_path / "run.jsonl"), str(tmp_path / "redecided.jsonl")
    run_probe(cases[:1], _policy(), StubModel([ACCEPTABLE]), src, corpus_sha256=digest, **QUIET)
    lines = open(src, encoding="utf-8").read().splitlines()
    row = json.loads(lines[-1])
    row["attempts"][-1]["response"] = ACCEPTABLE.replace("exe.comparison.main", "gone.0")
    lines[-1] = json.dumps(row)
    open(src, "w", encoding="utf-8").write("\n".join(lines) + "\n")

    redecide(cases, src, dst, **QUIET)

    record = read_run(dst)[1][cases[0].case_id]
    assert record["status"] == "error" and "gone.0" in record["error"]
