"""Phase 4 -- the feasibility probe runner (Sec. 9 of the draft).

Runs the full loop on each residual case: the Stage 1 evidence bundle, built
the way `/api/analyze` builds it but on the case's own database; constrained
generation (Stage 2); verification with probe-driven refinement and the
acceptance rule (Stage 3, Eq. 5); and rendering (Stage 4).

A run is a JSON-lines file. The first line is a header naming everything the
numbers depend on -- the frozen policy, the prompt and schema fingerprints, the
corpus and the code commit. Each later line is one case, with every attempt's
prompt and response, the token counts, the decision and the audit record, so
the run can be re-scored or audited without calling a model again.

The runner never scores. Recall and false-label rate need the instructors'
labels (Phase 3); a case's family is how it was generated, not what is wrong
with it, so it must not stand in for a label. `summarize` reports only what a
run itself establishes: outcomes per family, attempts, tokens and time.

Usage:
    python -m backend.probe run --policy policies/llama3.1-8b.json --per-family 13
    python -m backend.probe run --policy policies/claude-opus-5-5.json --run-index 2
    python -m backend.probe summarize <run.jsonl>
"""
import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import time
import traceback
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from backend.acceptance import decide_all
from backend.evidence import build_bundle, collect_schema_facts, llm_invocation_reason
from backend.generation import GenerationError, extract_json, generate
from backend.hypothesis import parse_hypothesis
from backend.instances import Instance
from backend.model_clients import ModelRefusal, model_for
from backend.model_policy import ModelPolicy, load_policy, prompt_fingerprint, schema_fingerprint
from backend.provenance import compute_provenance
from backend.query_executor import compare_results, execute_query, find_minimal_counterexample
from backend.rendering import LEVELS, audit_record, component_versions, render_student
from backend.sql_parser import compare_queries, parse_sql
from backend.verification import VerificationContext

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DERIVED = os.path.join(REPO, "external", "data", "derived")
CORPUS_PATH = os.path.join(DERIVED, "residual_probe_dev.json")
SAMPLE_PATH = os.path.join(DERIVED, "residual_sample_dev.json")   # the adjudicated 90
RUN_DIR = os.path.join(DERIVED, "probe_runs")
ITEM_ID_FORMAT = "A%03d"          # as on the raters' sheets (adjudication.py)
CASE_ID_CHARS = 12
AUDIT_LEVEL = 4
HEADER_KEYS = ("policy_fingerprint", "prompt_fingerprint", "schema_fingerprint",
               "run_index", "corpus_sha256")
FINAL = ("decided", "model_abstained", "not_invoked", "refused")   # "error" is retried


class ProbeError(RuntimeError):
    """The run cannot start or continue without mixing incomparable records."""


@dataclass(frozen=True)
class ProbeCase:
    case_id: str
    item_id: Optional[str]
    family: str
    db_id: str
    entry: Dict[str, Any] = field(compare=False, repr=False)


# ── the corpus ───────────────────────────────────────────────────────────────

def _key(entry: Dict[str, Any]) -> Tuple[str, str, str]:
    return entry["db_id"], entry["gold_sql"], entry["wrong_sql"]


def case_id_of(entry: Dict[str, Any]) -> str:
    return hashlib.sha256("\0".join(_key(entry)).encode("utf-8")).hexdigest()[:CASE_ID_CHARS]


def load_cases(corpus_path: str = CORPUS_PATH,
               sample_path: str = SAMPLE_PATH) -> Tuple[List[ProbeCase], str]:
    """The residual cases, in corpus order, and a digest of the corpus file.

    Adjudicated cases carry the item id the raters' sheets use, which follows
    the sample file's order.
    """
    with open(corpus_path, "rb") as handle:
        raw = handle.read()
    with open(sample_path, encoding="utf-8") as handle:
        items = {_key(e): ITEM_ID_FORMAT % (i + 1) for i, e in enumerate(json.load(handle))}
    cases = [ProbeCase(case_id_of(e), items.get(_key(e)), e["family"], e["db_id"], e)
             for e in json.loads(raw.decode("utf-8")) if e.get("outcome") == "RESIDUAL"]
    if len({c.case_id for c in cases}) != len(cases):
        raise ProbeError("two residual cases share a case id")
    return cases, hashlib.sha256(raw).hexdigest()


def select(cases: Sequence[ProbeCase], families: Optional[Iterable[str]] = None,
           per_family: Optional[int] = None, adjudicated_only: bool = False,
           limit: Optional[int] = None) -> List[ProbeCase]:
    """A deterministic subset: corpus order, first `per_family` of each family."""
    wanted = set(families) if families else None
    taken: Counter = Counter()
    out: List[ProbeCase] = []
    for case in cases:
        if wanted is not None and case.family not in wanted:
            continue
        if adjudicated_only and case.item_id is None:
            continue
        if per_family is not None and taken[case.family] >= per_family:
            continue
        taken[case.family] += 1
        out.append(case)
    return out[:limit] if limit is not None else out


# ── Stage 1, on the case's own database ──────────────────────────────────────

def edge_name(path: str) -> str:
    stem = os.path.splitext(os.path.basename(path))[0]
    return stem[len("edge_"):] if stem.startswith("edge_") else stem


def _edge_cases(entry: Dict[str, Any]) -> List[Dict[str, Any]]:
    edges = []
    for path in entry.get("edge_db_paths") or []:
        cmp = compare_results(execute_query(entry["gold_sql"], db_path=path),
                              execute_query(entry["wrong_sql"], db_path=path))
        edges.append({"name": edge_name(path), "description": "constructed instance",
                      "passed": cmp.are_equivalent, "comparison": cmp.to_dict()})
    return edges


def _provenance(entry: Dict[str, Any]) -> Dict[str, Any]:
    try:
        return compute_provenance(entry["gold_sql"], entry["wrong_sql"],
                                  query_type=entry.get("problem_type") or "DIVISION",
                                  db_path=entry["sqlite_path"]).to_dict()
    except Exception as exc:          # as in /api/analyze: a channel, not a crash
        return {"error": str(exc), "steps": [], "divergence_points": []}


def _schema(db_path: str):
    conn = sqlite3.connect(db_path)
    try:
        return collect_schema_facts(conn)
    finally:
        conn.close()


def _parsing(gold: str, wrong: str) -> Dict[str, Any]:
    base, student = parse_sql(gold), parse_sql(wrong)
    return {"base": base.to_dict(), "student": student.to_dict(),
            "diffs": [{"path": d.path, "base": d.base_value, "student": d.student_value,
                       "type": d.diff_type} for d in compare_queries(base, student)]}


def case_bundle(entry: Dict[str, Any]):
    """(bundle, invocation reason, verification instances) for one case."""
    db, gold, wrong = entry["sqlite_path"], entry["gold_sql"], entry["wrong_sql"]
    base, student = execute_query(gold, db_path=db), execute_query(wrong, db_path=db)
    comparison = compare_results(base, student).to_dict()
    edges = _edge_cases(entry)
    try:
        counterexample = find_minimal_counterexample(gold, wrong, db_path=db)
    except Exception:                 # as in /api/analyze: optional evidence
        counterexample = None
    problem = {"id": case_id_of(entry), "title": entry["db_id"],
               "type": entry.get("problem_type"), "question": entry.get("question"),
               "base_query": gold}
    bundle = build_bundle(problem, wrong, _parsing(gold, wrong),
                          {"base": base.to_dict(), "student": student.to_dict()},
                          comparison, _provenance(entry), edges,
                          counterexample=counterexample, schema_items=_schema(db),
                          db_path=db)
    reason = llm_invocation_reason(comparison, [], [], edges,
                                   query_failed=not student.success)
    instances = (Instance("main", db),) + tuple(
        Instance(edge_name(p), p) for p in entry.get("edge_db_paths") or [])
    return bundle, reason, instances


# ── one case ─────────────────────────────────────────────────────────────────

def _base_record(case: ProbeCase) -> Dict[str, Any]:
    return {"type": "case", "case_id": case.case_id, "item_id": case.item_id,
            "family": case.family, "db_id": case.db_id, "status": None,
            "reason": None, "error": None, "outcome": None, "proposed_labels": [],
            "released_labels": [], "model_abstention": None, "attempts": [],
            "calls": [], "feedback": {}, "audit": None}


def _decide(case: ProbeCase, bundle, hypothesis, instances,
            version_tag: str) -> Dict[str, Any]:
    entry = case.entry
    ctx = VerificationContext(entry["gold_sql"], entry["wrong_sql"], instances)
    [decision] = decide_all([hypothesis], ctx)
    task = {"case_id": case.case_id, "item_id": case.item_id, "db_id": case.db_id,
            "question": entry.get("question")}
    return {"status": "decided", "outcome": decision.outcome,
            "proposed_labels": list(decision.proposed),
            "released_labels": list(decision.labels),
            "feedback": {str(level): render_student(decision, hypothesis, decision.report,
                                                    entry["wrong_sql"], level).text
                         for level in LEVELS},
            "audit": audit_record(task, entry["wrong_sql"], entry["gold_sql"],
                                  [i.id for i in bundle.all_items()], hypothesis,
                                  decision, AUDIT_LEVEL, version_tag)}


def run_case(case: ProbeCase, policy: ModelPolicy, model) -> Dict[str, Any]:
    """Every stage for one case. Never raises: a failure is a recorded status."""
    record, started = _base_record(case), time.time()
    calls_before = len(getattr(model, "calls", []))
    try:
        bundle, reason, instances = case_bundle(case.entry)
        record["reason"] = reason
        if reason is None:
            record["status"] = "not_invoked"
        else:
            result = generate(bundle, model, reason, max_attempts=policy.max_attempts)
            record["attempts"] = [dict(a.__dict__) for a in result.attempts]
            if result.hypothesis is None:
                record.update(status="model_abstained", model_abstention=result.reason)
            else:
                record.update(_decide(case, bundle, result.hypothesis, instances,
                                      policy.version_tag()))
    except ModelRefusal as exc:
        record.update(status="refused", error=str(exc))
    except GenerationError as exc:               # transport: retried on resume
        record.update(status="error", error=str(exc))
    except Exception as exc:                     # a defect: recorded, counted, retried
        record.update(status="error", error="%s: %s\n%s" % (
            type(exc).__name__, exc, traceback.format_exc(limit=4)))
    record["calls"] = list(getattr(model, "calls", []))[calls_before:]
    record["seconds"] = round(time.time() - started, 2)
    return record


# ── a run ────────────────────────────────────────────────────────────────────

def _git_state() -> Dict[str, Any]:
    def git(*args):
        try:
            return subprocess.run(["git", *args], cwd=REPO, capture_output=True,
                                  text=True, timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""
    return {"commit": git("rev-parse", "HEAD") or None,
            "dirty": bool(git("status", "--porcelain", "--untracked-files=no"))}


def _header(policy: ModelPolicy, run_index: int, corpus_sha256: str) -> Dict[str, Any]:
    return {"type": "run", "policy": policy.name, "model": policy.model,
            "version_tag": policy.version_tag(),
            "policy_fingerprint": policy.fingerprint(),
            "prompt_fingerprint": policy.prompt_fingerprint,
            "schema_fingerprint": policy.schema_fingerprint,
            "run_index": run_index, "corpus_sha256": corpus_sha256,
            "components": component_versions(policy.version_tag()),
            "git": _git_state(), "started": time.strftime("%Y-%m-%dT%H:%M:%S%z")}


def _check_frozen(policy: ModelPolicy) -> None:
    """The policy must describe the prompt and schema this code actually sends."""
    if policy.prompt_fingerprint != prompt_fingerprint():
        raise ProbeError("policy %s was frozen against a different prompt than the code "
                         "builds; re-freeze it deliberately or restore the prompt" % policy.name)
    if policy.schema_fingerprint != schema_fingerprint():
        raise ProbeError("policy %s was frozen against a different output schema" % policy.name)


def read_run(path: str) -> Tuple[Optional[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """The header and the latest record per case (a retried case appears twice)."""
    if not os.path.exists(path):
        return None, {}
    header, records = None, {}
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            row = json.loads(line)
            if row.get("type") == "run":
                header = header or row
            elif row.get("type") == "case":
                records[row["case_id"]] = row
    return header, records


def _open_run(path: str, header: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    existing, records = read_run(path)
    if existing is None:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        _append(path, header)
        return {}
    for key in HEADER_KEYS:
        if existing.get(key) != header[key]:
            raise ProbeError("%s was written with a different %s; start a new run file"
                             % (path, key))
    # A resumed run may span code changes: record which commit each part ran on.
    _append(path, {"type": "resume", "git": header["git"], "started": header["started"]})
    return records


def _append(path: str, row: Dict[str, Any]) -> None:
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def run_probe(cases: Sequence[ProbeCase], policy: ModelPolicy, model, out_path: str,
              run_index: int = 1, corpus_sha256: str = "",
              log: Callable[..., None] = print) -> str:
    """Run every case not already finished in `out_path`, appending as it goes."""
    _check_frozen(policy)
    done = _open_run(out_path, _header(policy, run_index, corpus_sha256))
    todo = [c for c in cases if done.get(c.case_id, {}).get("status") not in FINAL]
    log("%d cases, %d already finished, %d to run" % (len(cases), len(cases) - len(todo), len(todo)))
    for k, case in enumerate(todo, 1):
        record = run_case(case, policy, model)
        _append(out_path, record)
        log("[%d/%d] %s %s %s %s (%.0fs)" % (
            k, len(todo), case.case_id, case.family, record["status"],
            record["outcome"] or "", record["seconds"]))
    return out_path


# ── re-deciding stored answers ───────────────────────────────────────────────

def _stored_hypothesis(record: Dict[str, Any], bundle):
    """The answer the parser accepted: the last attempt, which carries no error."""
    attempt = record["attempts"][-1]
    if attempt.get("error"):
        raise ProbeError("the last attempt of a decided case was rejected")
    return parse_hypothesis(extract_json(attempt["response"]), bundle)


def _redecided(case: ProbeCase, record: Dict[str, Any], version_tag: str) -> Dict[str, Any]:
    try:
        bundle, _, instances = case_bundle(case.entry)
        hypothesis = _stored_hypothesis(record, bundle)
        return {**record, **_decide(case, bundle, hypothesis, instances, version_tag),
                "redecided": True}
    except Exception as exc:                     # recorded: scoring then refuses the run
        return {**record, "status": "error", "redecided": True,
                "error": "redecide: %s: %s" % (type(exc).__name__, exc)}


def redecide(cases: Sequence[ProbeCase], src: str, dst: str,
             log: Callable[..., None] = print) -> str:
    """Apply today's verifier, acceptance rule and renderer to a run's stored answers.

    No model is called: each decided case's accepted answer is re-parsed against
    a freshly built bundle and decided again. Model abstentions are copied as
    they are. The new file keeps the source header's frozen keys, so it scores
    like the original, and records which run and commit it came from.
    """
    if os.path.exists(dst):
        raise ProbeError("%s exists; re-decide into a new file" % dst)
    header, records = read_run(src)
    if header is None:
        raise ProbeError("%s is not a probe run" % src)
    by_id = {c.case_id: c for c in cases}
    missing = sorted(set(records) - set(by_id))
    if missing:
        raise ProbeError("%d cases of %s are not in the corpus, e.g. %s"
                         % (len(missing), src, missing[0]))
    _append(dst, {**header, "redecided_from": src, "source_git": header.get("git"),
                  "git": _git_state(), "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                  "components": component_versions(header["version_tag"])})
    for case_id, record in records.items():
        if record["status"] == "decided":
            record = _redecided(by_id[case_id], record, header["version_tag"])
        _append(dst, record)
    log("re-decided %d of %d cases into %s" % (
        sum(r["status"] == "decided" for r in records.values()), len(records), dst))
    return dst


# ── what a run establishes on its own ────────────────────────────────────────

def summarize(records: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Outcome counts, attempts, tokens and time, per family and overall."""
    table: Dict[str, Counter] = defaultdict(Counter)
    for record in records:
        for row in (table[record["family"]], table["all"]):
            row["n"] += 1
            row[record["status"]] += 1
            if record["outcome"]:
                row[record["outcome"]] += 1
            if record.get("audit") and record["audit"]["A"].get("downgraded"):
                row["downgraded"] += 1
            row["attempts"] += len(record["attempts"])
            row["rejected_attempts"] += sum(1 for a in record["attempts"] if a.get("error"))
            row["input_tokens"] += sum(c.get("input_tokens") or 0 for c in record["calls"])
            row["output_tokens"] += sum(c.get("output_tokens") or 0 for c in record["calls"])
            row["seconds"] += record.get("seconds") or 0
    return {family: dict(row) for family, row in sorted(table.items())}


# ── command line ─────────────────────────────────────────────────────────────

def _default_out(policy: ModelPolicy, run_index: int) -> str:
    return os.path.join(RUN_DIR, "%s_run%d.jsonl" % (policy.name, run_index))


def _cmd_run(args) -> None:
    policy = load_policy(args.policy)
    cases, digest = load_cases()
    picked = select(cases, args.family, args.per_family, args.adjudicated, args.limit)
    model = model_for(policy)
    if hasattr(model, "verify_digest"):
        model.verify_digest()
    run_probe(picked, policy, model, args.out or _default_out(policy, args.run_index),
              run_index=args.run_index, corpus_sha256=digest)


def _cmd_summarize(args) -> None:
    header, records = read_run(args.run)
    if header is None:
        raise ProbeError("%s is not a probe run" % args.run)
    print("%s (run %s), %d cases" % (header["version_tag"], header["run_index"], len(records)))
    for family, row in summarize(records.values()).items():
        print(family, json.dumps(row, sort_keys=True))


def _cmd_redecide(args) -> None:
    cases, _ = load_cases()
    redecide(cases, args.run, args.out)


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m backend.probe")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="run the probe under one frozen policy")
    run.add_argument("--policy", required=True)
    run.add_argument("--run-index", type=int, default=1)
    run.add_argument("--family", action="append")
    run.add_argument("--per-family", type=int)
    run.add_argument("--adjudicated", action="store_true",
                     help="only the 90 items on the raters' sheets")
    run.add_argument("--limit", type=int)
    run.add_argument("--out")
    run.set_defaults(handler=_cmd_run)
    summary = sub.add_parser("summarize", help="outcomes of a run, per family")
    summary.add_argument("run")
    summary.set_defaults(handler=_cmd_summarize)
    again = sub.add_parser("redecide", help="re-check a run's stored answers under the "
                                            "current rules, without calling the model")
    again.add_argument("run")
    again.add_argument("--out", required=True)
    again.set_defaults(handler=_cmd_redecide)
    args = parser.parse_args(argv)
    args.handler(args)


if __name__ == "__main__":
    main()
