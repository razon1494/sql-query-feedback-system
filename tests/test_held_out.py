"""The held-out set: sealed once, then run whole under one frozen policy.

The 399 development cases shaped the prompt, so they cannot also measure it.
The properties pinned here are the ones that keep the second set untouched:

* it is read from Spider's test split and its own databases, and never mixed
  with the university cases, which belong to the development set;
* once sealed it cannot be regenerated or re-sealed, and an altered corpus is
  refused;
* a run needs committed code, and a second prompt or a second version of the
  code is refused for a policy that has already been run.
"""
import json
import os
import sqlite3
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend import held_out                                       # noqa: E402
from backend.probe import ProbeError                               # noqa: E402
from external.spider import gen_residual                           # noqa: E402
from external.spider.ingest import load_examples, sqlite_path_for  # noqa: E402

CLEAN = {"commit": "c1", "dirty": False}


def _entry(wrong, family="F3b"):
    return {"family": family, "db_id": "shop", "gold_sql": "SELECT a FROM t WHERE a > 1",
            "wrong_sql": wrong, "outcome": "RESIDUAL"}


@pytest.fixture
def paths(tmp_path):
    corpus, sample = tmp_path / "corpus.json", tmp_path / "sample.json"
    corpus.write_text(json.dumps([_entry("SELECT a FROM t WHERE a >= 1"),
                                  _entry("SELECT a FROM t JOIN u ON u.a = t.a", "F3c")]))
    sample.write_text("[]")
    return held_out.HeldOutPaths(str(corpus), str(sample), str(tmp_path / "manifest.json"),
                                 str(tmp_path / "runs"))


def _policy(fingerprint="p1"):
    return SimpleNamespace(name="open-weight", fingerprint=lambda: fingerprint)


def _past_run(paths, policy="open-weight", fingerprint="p1", commit="c1"):
    os.makedirs(paths.runs, exist_ok=True)
    header = {"type": "run", "policy": policy, "policy_fingerprint": fingerprint,
              "git": {"commit": commit, "dirty": False}}
    with open(os.path.join(paths.runs, "%s_run1.jsonl" % policy), "w") as handle:
        handle.write(json.dumps(header) + "\n")


# ── where the cases come from ────────────────────────────────────────────────

def test_the_test_split_reads_its_own_file_and_databases(tmp_path):
    db_dir = tmp_path / "test_database" / "shop"
    db_dir.mkdir(parents=True)
    sqlite3.connect(str(db_dir / "shop.sqlite")).close()
    (tmp_path / "test.json").write_text(json.dumps(
        [{"db_id": "shop", "question": "q", "query": "SELECT 1"}]))

    [example] = load_examples(str(tmp_path), split="test")

    assert example.sqlite_path == str(db_dir / "shop.sqlite")


def test_other_splits_still_read_the_shared_database_folder():
    assert sqlite_path_for("r", "shop") == os.path.join("r", "database", "shop", "shop.sqlite")


def test_the_held_out_split_refuses_the_university_cases():
    with pytest.raises(ValueError, match="development"):
        gen_residual.main(split="test", source="both", save=False)


def test_a_generated_held_out_corpus_is_never_overwritten(tmp_path, monkeypatch):
    monkeypatch.setattr(gen_residual, "_DERIVED_DIR", str(tmp_path))
    (tmp_path / "residual_probe_test.json").write_text("[]")
    with pytest.raises(FileExistsError):
        gen_residual.main(split="test", source="spider")


# ── the seal ─────────────────────────────────────────────────────────────────

def test_the_manifest_holds_counts_and_digests_but_no_queries(paths):
    manifest = held_out.seal(paths)
    assert manifest["cases"] == 2
    assert manifest["families"] == {"F3b": 1, "F3c": 1}
    with open(paths.manifest, encoding="utf-8") as handle:
        assert "SELECT" not in handle.read()


def test_sealing_twice_is_refused(paths):
    held_out.seal(paths)
    with pytest.raises(ProbeError, match="already sealed"):
        held_out.seal(paths)


def test_an_altered_corpus_is_refused(paths):
    held_out.seal(paths)
    with open(paths.corpus, "w") as handle:
        json.dump([_entry("SELECT a FROM t WHERE a >= 1")], handle)
    with pytest.raises(ProbeError, match="does not match"):
        held_out.load_sealed(paths)


def test_an_unsealed_set_cannot_be_loaded(paths):
    with pytest.raises(ProbeError, match="not sealed"):
        held_out.load_sealed(paths)


# ── one prompt, one version of the code ──────────────────────────────────────

def test_a_first_run_on_committed_code_is_allowed(paths):
    held_out.check_run_allowed(_policy(), CLEAN, paths.runs)


def test_uncommitted_code_is_refused(paths):
    with pytest.raises(ProbeError, match="uncommitted"):
        held_out.check_run_allowed(_policy(), {"commit": "c1", "dirty": True}, paths.runs)


def test_an_unknown_commit_is_refused(paths):
    with pytest.raises(ProbeError, match="commit"):
        held_out.check_run_allowed(_policy(), {"commit": None, "dirty": False}, paths.runs)


def test_a_second_prompt_is_refused(paths):
    _past_run(paths, fingerprint="p1")
    with pytest.raises(ProbeError, match="already run"):
        held_out.check_run_allowed(_policy("p2"), CLEAN, paths.runs)


def test_changed_code_is_refused_after_a_run(paths):
    _past_run(paths, commit="c0")
    with pytest.raises(ProbeError, match="already run"):
        held_out.check_run_allowed(_policy(), CLEAN, paths.runs)


def test_repeating_the_same_policy_and_code_is_allowed(paths):
    _past_run(paths)
    held_out.check_run_allowed(_policy(), CLEAN, paths.runs)


def test_another_model_is_judged_on_its_own_runs(paths):
    _past_run(paths, policy="proprietary", fingerprint="other", commit="c0")
    held_out.check_run_allowed(_policy(), CLEAN, paths.runs)
