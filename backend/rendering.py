"""Stage 4: evidence-preserving rendering (Sec. 5.4, 7.5, 7.6).

The renderer turns a decision into feedback without adding a fact. Every
sentence a student sees carries `supported_by`, the verified items it rests
on: a claim verified TRUE, a repair verified TRUE, the acceptance decision
itself (for the concept a label names), or the deterministic core's result
mismatch (for "your query is wrong"). A claim verified FALSE or UNKNOWN never
produces a sentence.

One interpretation choice, to raise with the co-author: the model's free-text
hint wording is never shown to students. Nothing can check that the prose of a
hint step states only what its cited claims say ("Bob is enrolled" can cite a
claim that says nothing about Bob). So student wording comes from the
templates below, over verified items only; the model's `hint_plan` decides the
order in which facts released at the same level appear; and the instructor
trace shows the model's own text, marked unverified.

Release levels (Sec. 7.5): L1 names the concept, L2 locates the block or
clause, L3 shows the counterexample, L4 offers the verified repair. Each level
extends the text of the level below it. An abstention carries verified facts
but no label, no concept and no repair, because a repair implies a diagnosis.
A rejection says only that the query is wrong.
"""
from __future__ import annotations

import platform
import re
import sqlite3
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from backend.acceptance import ABSTAIN, ACCEPT, REJECT, Decision, acceptance_path
from backend.sql_blocks import BlockError, find_block, split_blocks
from backend.verification import TRUE, VerificationReport

RENDERER_VERSION = "1.6.0"
LEVELS = (1, 2, 3, 4)
STRUCTURE_LEVEL, COUNTEREXAMPLE_LEVEL, REPAIR_LEVEL = 2, 3, 4
MAX_ROWS_SHOWN = 3

DECISION_ITEM = "decision"
CORE_ITEM = "core:result_mismatch"
REPAIR_ITEM = "repair"
BASE_SENTENCE = "Your query does not return the correct result."
TESTED_TAIL = "your query agrees with the correct answer on every database it was tested on."


# ══════════════════════════════════════════════════════════════════════
#  Output types
# ══════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class Sentence:
    text: str
    supported_by: Tuple[str, ...]


@dataclass(frozen=True)
class Feedback:
    level: int
    outcome: str
    labels: Tuple[str, ...]
    sentences: Tuple[Sentence, ...]

    @property
    def label(self) -> Optional[str]:
        return self.labels[0] if self.labels else None

    @property
    def text(self) -> str:
        return " ".join(s.text for s in self.sentences)

    def to_dict(self) -> Dict[str, Any]:
        return {"level": self.level, "outcome": self.outcome, "labels": list(self.labels),
                "text": self.text,
                "sentences": [{"text": s.text, "supported_by": list(s.supported_by)}
                              for s in self.sentences]}


@dataclass(frozen=True)
class ReleasePolicy:
    """Which level a student sees on a given attempt (Sec. 7.5)."""
    max_level: int = REPAIR_LEVEL
    attempts_per_level: int = 1

    def __post_init__(self):
        if self.max_level not in LEVELS:
            raise ValueError("max_level must be one of %s" % (LEVELS,))
        if not isinstance(self.attempts_per_level, int) or self.attempts_per_level < 1:
            raise ValueError("attempts_per_level must be a positive integer")

    def level_for(self, attempt: int) -> int:
        if not isinstance(attempt, int) or attempt < 1:
            raise ValueError("attempt must be a positive integer")
        return min(self.max_level, 1 + (attempt - 1) // self.attempts_per_level)


# ══════════════════════════════════════════════════════════════════════
#  Naming things in student terms
# ══════════════════════════════════════════════════════════════════════

_CONTEXT_NAMES = {
    "ROOT": "the main query", "EXISTS": "the subquery inside EXISTS",
    "NOT EXISTS": "the subquery inside NOT EXISTS", "IN": "the subquery after IN",
    "NOT IN": "the subquery after NOT IN", "SCALAR": "the scalar subquery",
    "FROM": "the derived table in FROM",
}
_ORDINALS = ("first", "second", "third", "fourth", "fifth")


def _split(sql: str, prefix: str) -> tuple:
    try:
        return split_blocks(sql, prefix)
    except BlockError:
        return ()


@dataclass(frozen=True)
class _Context:
    blocks: tuple
    report: VerificationReport

    def name(self, block_id: Any) -> str:
        """A block as the student would point at it, never its id."""
        block = find_block(self.blocks, block_id) if self.blocks else None
        if block is None:
            return "one part of your query"
        name = _CONTEXT_NAMES.get(block.context, "a subquery")
        same = [b.id for b in self.blocks if b.context == block.context]
        rank = same.index(block.id)
        if block.context != "ROOT" and len(same) > 1 and rank < len(_ORDINALS):
            name = name.replace("the ", "the %s " % _ORDINALS[rank], 1)
        return name


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]


def _row(row: Mapping[str, Any]) -> str:
    return ", ".join("%s = %s" % (str(k).split(":", 1)[-1], v) for k, v in row.items())


def _rows(rows: Sequence[Mapping[str, Any]]) -> str:
    shown = ["(%s)" % _row(r) for r in rows[:MAX_ROWS_SHOWN]]
    more = len(rows) - len(shown)
    return "; ".join(shown) + (" and %d more" % more if more > 0 else "")


def _join_kind(value: Any) -> str:
    words = [w for w in str(value).upper().split() if w not in ("JOIN", "OUTER")]
    return " ".join(words) or "INNER"


def _truthy(value: Any) -> bool:
    return value is True or str(value).strip().lower() in ("true", "1", "yes")


# ══════════════════════════════════════════════════════════════════════
#  Claim templates: one per registered claim type
# ══════════════════════════════════════════════════════════════════════

class Template(NamedTuple):
    level: int
    render: Callable[[Dict[str, Any], _Context], str]


def _counterexample_text(instance_id: Any, report: VerificationReport) -> str:
    item = next((c for c in report.counterexamples if c.id == instance_id), None)
    if item is None:
        return ("On one of the provided databases, your query and the correct answer "
                "return different rows.")
    mutations = item.content.get("instance", {}).get("mutations", [])
    change = "; ".join(m["description"] for m in mutations if m.get("description"))
    comparison = item.content.get("comparison", {})
    effects = []
    if comparison.get("extra_rows"):
        effects.append("returns %s, which the correct answer does not include"
                       % _rows(comparison["extra_rows"]))
    if comparison.get("missing_rows"):
        effects.append("misses %s, which the correct answer includes"
                       % _rows(comparison["missing_rows"]))
    effect = " and ".join(effects) or "returns different rows from the correct answer"
    return "Try this change to the data: %s. Your query then %s." % (
        change or "a small edit to one table", effect)


_LITERAL_RE = re.compile(r"('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")")


def _tidy(predicate: Any) -> str:
    """A predicate as a student should read it: whitespace runs collapsed.

    Spider's reference SQL is often written `count(*)  >  2`. Quoted literals
    are left exactly as written, since spaces inside them are data.
    """
    parts = _LITERAL_RE.split(str(predicate))
    return "".join(p if i % 2 else re.sub(r"\s+", " ", p) for i, p in enumerate(parts)).strip()


def _grouping(c, ctx):
    clause = "groups its rows with GROUP BY" if _truthy(c["present"]) else "has no GROUP BY clause"
    return "%s %s." % (_cap(ctx.name(c["block"])), clause)


CLAIM_TEMPLATES: Mapping[str, Template] = {
    "uncorrelated_existential": Template(STRUCTURE_LEVEL, lambda c, ctx: (
        "%s does not refer to any column of the outer query, so it gives the same "
        "answer for every outer row." % _cap(ctx.name(c["student_block"])))),
    "binding_deficit": Template(STRUCTURE_LEVEL, lambda c, ctx: (
        "%s never refers to %s from the outer query, so it is not tied to the row "
        "being checked." % (_cap(ctx.name(c["student_block"])), c["missing_outer_alias"]))),
    "extraneous_join": Template(STRUCTURE_LEVEL, lambda c, ctx: (
        "%s joins the table %s, which the reference solution does not use there."
        % (_cap(ctx.name(c["student_block"])), c["table"]))),
    "join_type_difference": Template(STRUCTURE_LEVEL, lambda c, ctx: (
        "Your query uses a %s JOIN, and the reference solution uses a different kind "
        "of join." % _join_kind(c["student_join"]))),
    "grouping_clause_present": Template(STRUCTURE_LEVEL, _grouping),
    "task_expresses_universal_coverage": Template(STRUCTURE_LEVEL, lambda c, ctx: (
        "The question asks for something that must hold for every item in a set, "
        "not just for at least one.")),
    "instance_discriminates": Template(COUNTEREXAMPLE_LEVEL, lambda c, ctx: (
        _counterexample_text(c["instance"], ctx.report))),
    "unmatched_key_counterexample": Template(COUNTEREXAMPLE_LEVEL, lambda c, ctx: (
        "%s The rows that differ involve the value %s."
        % (_counterexample_text(c["instance"], ctx.report), c["unmatched_key"]))),
    "divisor_element_missing": Template(COUNTEREXAMPLE_LEVEL, lambda c, ctx: (
        "Your result includes %s, although it has no match for %s."
        % (c["tuple"], c["missing_element"]))),
    "repair_eliminates_divergence": Template(REPAIR_LEVEL, lambda c, ctx: (
        "If you replace `%s` with `%s`, %s"
        % (_tidy(c["student_predicate"]), _tidy(c["reference_predicate"]), TESTED_TAIL))),
}

_REPAIR_TEMPLATES: Mapping[str, Callable[[Dict[str, Any], _Context], str]] = {
    "add_correlation": lambda r, ctx: "Add the condition `%s` to %s." % (
        _tidy(r["candidate_predicate"]), ctx.name(r["target_block"])),
    "replace_predicate": lambda r, ctx: "In %s, replace `%s` with `%s`." % (
        ctx.name(r["target_block"]), _tidy(r["student_predicate"]),
        _tidy(r["candidate_predicate"])),
    "remove_join": lambda r, ctx: "Remove the table %s, and its join condition, from %s." % (
        r["table"], ctx.name(r["target_block"])),
}

# L1: the concept a released label names. Supported by the decision itself.
CONCEPTS: Mapping[str, str] = {
    "CORRELATION_ERROR": "Your subquery is evaluated once for the whole query, not once "
                         "for each row of the outer query.",
    "QUANTIFICATION_ERROR": "The question asks for something that must hold for every "
                            "item, but your query only checks that it holds for at least one.",
    "JOIN_TYPE_CONFUSION": "Your query uses a kind of join that keeps or drops the wrong "
                           "rows when a row has no match.",
    "MISSING_OR_WEAKENED_PREDICATE": "One of your conditions is missing, or lets through "
                                     "rows it should exclude.",
    "MISSING_JOIN_CONDITION": "Your query combines rows from tables without saying how "
                              "they are related.",
    "Other-Predicate-Boundary": "A boundary in one of your conditions is off: it includes "
                                "or excludes values at the edge.",
    "Other-Extraneous-Join": "Your query joins a table the question does not need, and "
                             "that changes which rows come back.",
    "Other-Candidate-Cause": "One specific part of your query is responsible for the "
                             "wrong result.",
}
GENERIC_CONCEPT = "Part of your query does not express what the question asks."


def concept_for(label: str) -> str:
    return CONCEPTS.get(label, GENERIC_CONCEPT)


# ══════════════════════════════════════════════════════════════════════
#  Student feedback
# ══════════════════════════════════════════════════════════════════════

def _verified_in_plan_order(hypothesis, report: VerificationReport) -> List[int]:
    """Indexes of claims verified TRUE: hint-plan order first, then the rest."""
    claims = hypothesis.claims
    verified = {r.index for r in report.claims
                if r.verdict == TRUE and 0 <= r.index < len(claims)
                and r.type == claims[r.index]["type"]}
    planned = [i for step in hypothesis.hint_plan for i in step.get("supported_by", ())]
    ordered = list(dict.fromkeys(i for i in planned if i in verified))
    return ordered + sorted(verified - set(ordered))


def _verified_repair(hypothesis, report: VerificationReport) -> Optional[Dict[str, Any]]:
    repair = hypothesis.repair
    if not repair or report.repair is None or report.repair.verdict != TRUE:
        return None
    return repair if repair["type"] in _REPAIR_TEMPLATES else None


def _squash(predicate: Any) -> str:
    return re.sub(r"\s+", "", str(predicate)).upper()


def _restated_by_repair(claim: Dict[str, Any], repair: Optional[Dict[str, Any]]) -> bool:
    """A divergence claim naming the very swap the verified repair makes.

    Both would render as "replace X with Y ... agrees on every database", so the
    claim is folded into the repair sentence, which then cites both items.
    """
    return (repair is not None and repair["type"] == "replace_predicate"
            and claim["type"] == "repair_eliminates_divergence"
            and _squash(claim["student_predicate"]) == _squash(repair["student_predicate"])
            and _squash(claim["reference_predicate"]) == _squash(repair["candidate_predicate"]))


def _repair_sentence(repair: Optional[Dict[str, Any]], ctx: _Context,
                     folded: Tuple[str, ...]) -> Tuple[Sentence, ...]:
    if repair is None:
        return ()
    text = "%s With that change, %s" % (_REPAIR_TEMPLATES[repair["type"]](repair, ctx), TESTED_TAIL)
    return (Sentence(text, folded + (REPAIR_ITEM,)),)


def _fact_sentences(hypothesis, report, ctx, level: int, diagnosed: bool) -> Tuple[Sentence, ...]:
    order = _verified_in_plan_order(hypothesis, report)
    repair = _verified_repair(hypothesis, report)
    out: List[Sentence] = []
    for current in range(STRUCTURE_LEVEL, level + 1):
        if current == REPAIR_LEVEL and not diagnosed:
            break
        folded: List[str] = []
        for i in order:
            claim = hypothesis.claims[i]
            template = CLAIM_TEMPLATES[claim["type"]]
            if template.level != current:
                continue
            if current == REPAIR_LEVEL and _restated_by_repair(claim, repair):
                folded.append("claim:%d" % i)
                continue
            out.append(Sentence(template.render(claim, ctx), ("claim:%d" % i,)))
        if current == REPAIR_LEVEL:
            out.extend(_repair_sentence(repair, ctx, tuple(folded)))
    return tuple(out)


def _check_level(level: Any) -> None:
    if level not in LEVELS:
        raise ValueError("level must be one of %s" % (LEVELS,))


def render_student(decision: Decision, hypothesis, report: Optional[VerificationReport],
                   student_sql: str, level: int) -> Feedback:
    """The feedback a student sees at one release level."""
    _check_level(level)
    if decision.outcome not in (ACCEPT, ABSTAIN, REJECT):
        raise ValueError("unknown outcome %r" % (decision.outcome,))
    base = (Sentence(BASE_SENTENCE, (CORE_ITEM,)),)
    if decision.outcome == REJECT or report is None:
        return Feedback(level, decision.outcome, (), base)
    ctx = _Context(_split(student_sql, "S"), report)
    diagnosed = decision.outcome == ACCEPT
    head = (tuple(Sentence(concept_for(label), (DECISION_ITEM,)) for label in decision.labels)
            if diagnosed else base)
    facts = _fact_sentences(hypothesis, report, ctx, level, diagnosed)
    return Feedback(level, decision.outcome, decision.labels if diagnosed else (), head + facts)


# ══════════════════════════════════════════════════════════════════════
#  Instructor trace and audit record
# ══════════════════════════════════════════════════════════════════════

def _blocks_dict(sql: str, prefix: str) -> List[Dict[str, Any]]:
    return [{"id": b.id, "context": b.context, "text": b.text} for b in _split(sql, prefix)]


def _rule_dict(label: Optional[str]) -> Dict[str, Any]:
    contract, candidate_only = acceptance_path(label) if label else (None, False)
    if contract is None:
        return {"label": label, "min_rung": None, "source": "no LLM acceptance path",
                "obligations": [], "candidate_only": False}
    return {"label": label, "min_rung": contract.min_rung, "source": contract.source,
            "obligations": [{"name": o.name, "claim_types": sorted(o.claim_types),
                             "repair": o.repair} for o in contract.obligations],
            "candidate_only": candidate_only}


def _hypothesis_dict(h) -> Dict[str, Any]:
    return {"labels": list(h.labels), "claims": [dict(c) for c in h.claims],
            "evidence_ids": {k: list(v) for k, v in h.evidence_ids.items()},
            "repair": dict(h.repair) if h.repair else None,
            "confidence": h.confidence, "recommendation": h.recommendation,
            "hint_plan": [{**s, "supported_by": list(s.get("supported_by", ()))}
                          for s in h.hint_plan]}


def _claim_dict(hypothesis, r) -> Dict[str, Any]:
    claim = dict(hypothesis.claims[r.index]) if 0 <= r.index < len(hypothesis.claims) else None
    return {"index": r.index, "type": r.type, "verdict": r.verdict, "rung": r.rung,
            "reason": r.reason, "claim": claim}


def _report_dict(hypothesis, report: Optional[VerificationReport]) -> Dict[str, Any]:
    if report is None:
        return {"claims": [], "repair": None, "counterexamples": []}
    repair = None
    if report.repair is not None:
        r = report.repair
        repair = {"proposed": dict(hypothesis.repair) if hypothesis.repair else None,
                  "verdict": r.verdict, "rung": r.rung, "local": r.local,
                  "reason": r.reason, "repaired_sql": r.repaired_sql}
    counterexamples = [{"id": c.id, "kind": c.kind,
                        "mutations": c.content.get("instance", {}).get("mutations", []),
                        "comparison": c.content.get("comparison", {})}
                       for c in report.counterexamples]
    return {"claims": [_claim_dict(hypothesis, r) for r in report.claims],
            "repair": repair, "counterexamples": counterexamples}


def _decision_dict(decision: Decision) -> Dict[str, Any]:
    return {"outcome": decision.outcome, "proposed": list(decision.proposed),
            "labels": list(decision.labels), "sigma": decision.sigma,
            "downgraded": decision.downgraded, "reasons": list(decision.reasons)}


def render_instructor(decision: Decision, hypothesis, report: Optional[VerificationReport],
                      student_sql: str, reference_sql: str) -> Dict[str, Any]:
    """Everything behind the student text, including what was not released."""
    return {
        **_decision_dict(decision),
        "acceptance_rule": _rule_dict(decision.proposed[0] if decision.proposed else None),
        **_report_dict(hypothesis, report),
        "student_blocks": _blocks_dict(student_sql, "S"),
        "reference_blocks": _blocks_dict(reference_sql, "R"),
        "model_hint_plan": [{"text": s["text"], "supported_by": list(s.get("supported_by", ())),
                             "verified_for_students": False} for s in hypothesis.hint_plan],
        "feedback_by_level": {lvl: render_student(decision, hypothesis, report, student_sql,
                                                  lvl).to_dict() for lvl in LEVELS},
    }


def component_versions(model_version: str) -> Dict[str, str]:
    return {"renderer": RENDERER_VERSION, "model": model_version,
            "sqlite": sqlite3.sqlite_version, "python": platform.python_version()}


def audit_record(task: Mapping[str, Any], student_sql: str, reference_sql: str,
                 evidence_ids: Sequence[str], hypothesis, decision: Decision,
                 level: int, model_version: str) -> Dict[str, Any]:
    """rho = <T, q_s, E, h, V, A, F, nu> (Sec. 7.6), JSON-serialisable."""
    _check_level(level)
    report = decision.report
    generated = [c.id for c in report.counterexamples] if report else []
    return {
        "T": {**dict(task), "reference_sql": reference_sql},
        "q_s": student_sql,
        "E": list(dict.fromkeys(list(evidence_ids) + generated)),
        "h": _hypothesis_dict(hypothesis),
        "V": _report_dict(hypothesis, report),
        "A": _decision_dict(decision),
        "F": render_student(decision, hypothesis, report, student_sql, level).to_dict(),
        "nu": component_versions(model_version),
    }
