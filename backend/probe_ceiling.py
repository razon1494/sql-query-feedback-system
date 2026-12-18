"""Phase 4: the perfect-proposer ceiling of the feasibility probe.

The probe measures a model and an architecture together. To tell them apart,
this hands the real verifier (Stage 3) and acceptance rule (Eq. 5) the answer
a perfect model would give for each residual case -- built from the reference
and the student query, by the corruption the family applied -- and records
what is released. A case the ceiling does not accept is one no model could get
accepted with that answer; a case it accepts and a model did not is the
model's to win.

The answers, per family:
  F3a  uncorrelated EXISTS  CORRELATION_ERROR: the subquery binds nothing
                            outside itself; add the correlation the reference's
                            IN operand implies
  F3b  weakened predicate   MISSING_OR_WEAKENED_PREDICATE: swap the weakened
                            comparison for the reference's
  F3c  extraneous join      Other-Extraneous-Join: remove the table the
                            corresponding reference block does not use

A case whose answer cannot be written in the hypothesis language is counted as
NO_ORACLE with the reason, never guessed at. No model is called.

    python -m backend.probe_ceiling [--family F3a] [--out rows.jsonl]
"""
import argparse
import json
import re
from collections import Counter, defaultdict
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from backend.hypothesis import parse_hypothesis
from backend.probe import ProbeCase, _decide, case_bundle, load_cases, select
from backend.sql_blocks import Block, BlockError, blank_strings, split_blocks

ORACLE_TAG = "oracle"
NO_ORACLE = "NO_ORACLE"

_CMP_RE = re.compile(r"([\w.]+(?:\([^()]*\))?)\s*(>=|<=|<>|!=|=|<|>)\s*"
                     r"('(?:[^']|'')*'|\"[^\"]*\"|[\w.]+)")
_IN_LHS_RE = re.compile(r"([\w.]+)\s+(?:NOT\s+)?IN\s*\(", re.IGNORECASE)
_SELECT_COL_RE = re.compile(r"^\s*SELECT\s+(?:DISTINCT\s+)?([\w.]+)\s+FROM", re.IGNORECASE)

Answer = Tuple[str, List[Dict[str, Any]], Dict[str, Any]]   # label, claims, repair


class NoOracle(Exception):
    """The perfect answer cannot be written in the hypothesis language."""


def _name(block: Block) -> str:
    alias, table = block.tables[0]
    return alias or table


def _qualified(column: str, block: Block) -> str:
    return column if "." in column else "%s.%s" % (_name(block), column)


# ── the answer per family ────────────────────────────────────────────────────

def _uncorrelated_exists(entry, student: Sequence[Block]) -> Answer:
    operands = [b for b in student if b.context in ("EXISTS", "NOT EXISTS")]
    if len(operands) != 1:
        raise NoOracle("%d EXISTS blocks" % len(operands))
    inner = operands[0]
    outer = next(b for b in student if b.id == inner.parent)
    lhs = _IN_LHS_RE.search(blank_strings(entry["gold_sql"]))
    column = _SELECT_COL_RE.search(inner.own_text)
    if not (lhs and column):
        raise NoOracle("cannot read the IN operand or the inner SELECT column")
    outer_col = _qualified(lhs.group(1), outer)
    if outer_col.split(".")[0].lower() in {_name(inner).lower(), inner.tables[0][1].lower()}:
        raise NoOracle("outer and inner blocks share a name; the correlation needs an alias")
    predicate = "%s = %s" % (_qualified(column.group(1), inner), outer_col)
    return ("CORRELATION_ERROR",
            [{"type": "uncorrelated_existential", "student_block": inner.id}],
            {"type": "add_correlation", "target_block": inner.id,
             "candidate_predicate": predicate})


def _squash(text: str) -> str:
    return re.sub(r"\s+", "", text).lower()


def _comparisons(sql: str) -> Dict[str, str]:
    """Each comparison, whitespace collapsed, mapped to its lowercased left side."""
    return {re.sub(r"\s+", " ", sql[m.start():m.end()]): m.group(1).lower()
            for m in _CMP_RE.finditer(blank_strings(sql))}


def _as_written(sql: str, collapsed: str) -> str:
    pattern = r"\s*".join(re.escape(token) for token in collapsed.split(" "))
    found = re.search(pattern, sql)
    return found.group(0) if found else collapsed


def _weakened_predicate(entry, student: Sequence[Block]) -> Answer:
    wrong, gold = _comparisons(entry["wrong_sql"]), _comparisons(entry["gold_sql"])
    wrong_keys = {_squash(w) for w in wrong}
    changed = [w for w in wrong if _squash(w) not in {_squash(g) for g in gold}]
    if len(changed) != 1:
        raise NoOracle("%d changed comparisons" % len(changed))
    partners = [g for g, lhs in gold.items()
                if lhs == wrong[changed[0]] and _squash(g) not in wrong_keys]
    if len(partners) != 1:
        raise NoOracle("%d reference partners" % len(partners))
    old = _as_written(entry["wrong_sql"], changed[0])
    holders = [b for b in student if old in b.own_text]
    if len(holders) != 1:
        raise NoOracle("the predicate is in %d blocks" % len(holders))
    return ("MISSING_OR_WEAKENED_PREDICATE", [],
            {"type": "replace_predicate", "target_block": holders[0].id,
             "student_predicate": old, "candidate_predicate": partners[0]})


def _extraneous_join(entry, student: Sequence[Block]) -> Answer:
    reference = {b.id[1:]: b for b in split_blocks(entry["gold_sql"], "R")}
    for block in student:
        twin = reference.get(block.id[1:])
        if twin is None:
            continue
        used = {table.lower() for _alias, table in twin.tables}
        extra = [table for _alias, table in block.tables[1:] if table.lower() not in used]
        if extra:
            return ("Other-Extraneous-Join",
                    [{"type": "extraneous_join", "student_block": block.id, "table": extra[0]}],
                    {"type": "remove_join", "target_block": block.id, "table": extra[0]})
    raise NoOracle("no extra joined table")


BUILDERS = {"F3a": _uncorrelated_exists, "F3b": _weakened_predicate, "F3c": _extraneous_join}


def oracle_hypothesis(entry: Dict[str, Any], bundle):
    """The perfect answer for one case, parsed like a model's. Raises NoOracle."""
    if entry["family"] not in BUILDERS:
        raise NoOracle("no answer builder for family %s" % entry["family"])
    try:
        student = split_blocks(entry["wrong_sql"], "S")
    except BlockError as exc:
        raise NoOracle("student query not split: %s" % exc)
    label, claims, repair = BUILDERS[entry["family"]](entry, student)
    cite = [bundle.all_items()[0].id]
    return parse_hypothesis({"labels": [label], "claims": claims, "evidence_ids": {label: cite},
                             "repair": repair, "confidence": 1.0, "recommendation": "accept"},
                            bundle)


# ── running it ───────────────────────────────────────────────────────────────

def ceiling_case(case: ProbeCase) -> Dict[str, Any]:
    row = {"case_id": case.case_id, "item_id": case.item_id, "family": case.family}
    bundle, _, instances = case_bundle(case.entry)
    try:
        hypothesis = oracle_hypothesis(case.entry, bundle)
    except NoOracle as exc:
        return {**row, "outcome": NO_ORACLE, "released_labels": [], "reasons": [str(exc)],
                "repair": None}
    decided = _decide(case, bundle, hypothesis, instances, ORACLE_TAG)
    return {**row, "outcome": decided["outcome"],
            "released_labels": decided["released_labels"],
            "reasons": decided["audit"]["A"]["reasons"], "repair": hypothesis.repair}


def tabulate(rows: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, int]]:
    """Outcome counts per family and overall; an ACCEPT is split by released label."""
    table: Dict[str, Counter] = defaultdict(Counter)
    for row in rows:
        key = row["outcome"]
        if key == "ACCEPT":
            key = "ACCEPT:" + ",".join(row["released_labels"])
        for family in (row["family"], "all"):
            table[family]["n"] += 1
            table[family][key] += 1
    return {family: dict(counts) for family, counts in sorted(table.items())}


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m backend.probe_ceiling")
    parser.add_argument("--family", action="append")
    parser.add_argument("--out", help="write one JSON row per case")
    args = parser.parse_args(argv)
    cases, _ = load_cases()
    rows = [ceiling_case(c) for c in select(cases, args.family)]
    if args.out:
        with open(args.out, "x", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row) + "\n")
    for family, counts in tabulate(rows).items():
        print(family, json.dumps(counts, sort_keys=True))


if __name__ == "__main__":
    main()
