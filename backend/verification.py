"""Stage 3 (Phase 1.4) -- executable verification.

Takes a well-formed hypothesis from Stage 2 and checks it against facts the
deterministic side establishes, never against anything the model said. Five
kinds of check, after Sec. 5.3 of the draft:

* claim verification   -- each claim in phi, by a verifier for its type;
* repair verification  -- the typed edit is applied in a sandbox and run on
                          every available instance;
* counterexample       -- a named instance is checked to be constraint-valid
  verification            and to separate the two queries;
* minimality           -- the locality condition of Sec. 7.4, enforced by the
                          repair appliers in `repairs.py`;
* conflict checking    -- a FALSE verdict *is* a conflict with a fact.

Every verdict is TRUE, FALSE or UNKNOWN, and carries the evidence rung that
settled it (E_str < E_exe < E_prov < E_cex). TRUE and FALSE are only returned
when a fact settles the question; anything short of that is UNKNOWN, which by
Eq. (5) can only ever produce an abstention. That asymmetry is what Theorem 2
needs from this module.

What this module does **not** decide is the outcome. Weighing the verdicts
against a label's acceptance contract, and the discriminating-repair
comparison of Sec. 7.4, belong to Phase 1.5.

Counterexample generation runs here because it is how a verifier obtains the
facts it needs: when no shipped instance separates the queries, a constructed
one is sought (Sec. 8.4's probe loop), returned as E_cex evidence, and the
repair is then checked on it too.
"""
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Tuple

from backend.evidence import EvidenceBundle, EvidenceItem
from backend.instances import (
    Instance, Observation, emptied_table_instances, find_instance, generate_counterexample,
    observe, open_instance,
)
from backend.repairs import FALSE_EDIT, OK, REPAIRERS, RepairEdit, replace_anywhere
from backend.sql_blocks import (
    Block, BlockError, compiles, engine_free_references, find_block,
    free_aliases, schema_of, split_blocks, unquote,
)

TRUE, FALSE, UNKNOWN = "TRUE", "FALSE", "UNKNOWN"
RUNGS = ("E_str", "E_exe", "E_prov", "E_cex", "E_formal")
UNIVERSAL_COVERAGE = "UNIVERSAL_COVERAGE"
GENERATE_MODES = ("never", "if_needed", "always")

Verdict = Tuple[str, Optional[str], str]          # (verdict, rung, reason)


@dataclass(frozen=True)
class VerificationContext:
    reference_sql: str
    student_sql: str
    instances: Tuple[Instance, ...]               # the first is the shipped main instance
    bundle: Optional[EvidenceBundle] = None
    task_intent: Optional[str] = None             # instructor annotation, e.g. UNIVERSAL_COVERAGE


@dataclass(frozen=True)
class ClaimResult:
    index: int
    type: str
    verdict: str
    rung: Optional[str]
    reason: str


@dataclass(frozen=True)
class RepairResult:
    verdict: str
    rung: Optional[str]
    local: bool
    reason: str
    repaired_sql: Optional[str] = None


@dataclass(frozen=True)
class VerificationReport:
    claims: Tuple[ClaimResult, ...]
    repair: Optional[RepairResult]
    counterexamples: Tuple[EvidenceItem, ...] = field(default_factory=tuple)

    @property
    def conflicts(self) -> Tuple[str, ...]:
        """Every verified-false item: the reject clause of Eq. (5) reads this."""
        out = ["claim %d (%s): %s" % (c.index, c.type, c.reason)
               for c in self.claims if c.verdict == FALSE]
        if self.repair and self.repair.verdict == FALSE:
            out.append("repair: %s" % self.repair.reason)
        return tuple(out)

    def to_dict(self) -> Dict[str, Any]:
        return {"claims": [dict(c.__dict__) for c in self.claims],
                "repair": dict(self.repair.__dict__) if self.repair else None,
                "counterexamples": [c.to_dict() for c in self.counterexamples],
                "conflicts": list(self.conflicts)}


# ── facts, computed once per verification ────────────────────────────────────

class _Facts:
    """Blocks, schema, an engine connection and observations, cached."""

    def __init__(self, ctx: VerificationContext):
        self.ctx = ctx
        self.instances: List[Instance] = list(ctx.instances)
        self.conn, _ = open_instance(ctx.instances[0])
        self.schema = schema_of(self.conn)
        self._blocks = {"S": _split(ctx.student_sql, "S"), "R": _split(ctx.reference_sql, "R")}
        self._observed: Dict[str, Observation] = {}

    def close(self) -> None:
        self.conn.close()

    def blocks(self, side: str) -> Optional[Tuple[Block, ...]]:
        return self._blocks[side]

    def instance(self, instance_id: Any) -> Optional[Instance]:
        return next((i for i in self.instances if i.id == str(instance_id)), None)

    def observe(self, instance: Instance) -> Observation:
        if instance.id not in self._observed:
            self._observed[instance.id] = observe(
                instance, self.ctx.reference_sql, self.ctx.student_sql)
        return self._observed[instance.id]

    def add(self, instance: Instance, obs: Observation) -> None:
        self.instances.append(instance)
        self._observed[instance.id] = obs

    def rung_of(self, instance: Instance) -> str:
        """The shipped main instance is observed divergence; anything
        constructed to separate the queries is a counterexample."""
        return "E_exe" if instance.id == self.ctx.instances[0].id else "E_cex"

    def binding(self, side: str, block: Block) -> Optional[Set[str]]:
        """Free aliases of `block`, only when text and engine agree."""
        blocks = self.blocks(side)
        text = free_aliases(blocks, block.id, self.schema)
        engine = engine_free_references(self.conn, blocks, block.id)
        if text is None or engine is None or engine != bool(text):
            return None
        return text


def _split(sql: str, prefix: str) -> Optional[Tuple[Block, ...]]:
    try:
        return split_blocks(sql, prefix)
    except BlockError:
        return None


def _block(facts: _Facts, side: str, block_id: Any) -> Tuple[Optional[Block], Optional[Verdict]]:
    """The named block, or the verdict to return when it cannot be had."""
    blocks = facts.blocks(side)
    if blocks is None:
        return None, (UNKNOWN, None, "query could not be split into blocks")
    block = find_block(blocks, block_id)
    if block is None:
        return None, (FALSE, "E_str", "there is no block %s" % block_id)
    return block, None


def _side_of(block_id: Any) -> Optional[str]:
    head = str(block_id).strip()[:1].upper()
    return head if head in ("S", "R") else None


# ── claim verifiers ──────────────────────────────────────────────────────────

def _binding_deficit(claim, facts: _Facts) -> Verdict:
    alias = unquote(str(claim["missing_outer_alias"]))
    ref, refusal = _block(facts, "R", claim["reference_block"])
    if refusal:
        return refusal
    stu, refusal = _block(facts, "S", claim["student_block"])
    if refusal:
        return refusal
    ref_free = facts.binding("R", ref)
    if ref_free is None:
        return UNKNOWN, None, "reference binding of %s undecided" % ref.id
    if alias not in ref_free:
        return FALSE, "E_str", "%s does not reference %s either" % (ref.id, alias)
    stu_free = facts.binding("S", stu)
    if stu_free is None:
        return UNKNOWN, None, "student binding of %s undecided" % stu.id
    if alias in stu_free:
        return FALSE, "E_str", "%s does reference %s" % (stu.id, alias)
    return TRUE, "E_str", "%s binds %s and %s does not" % (ref.id, alias, stu.id)


def _uncorrelated_existential(claim, facts: _Facts) -> Verdict:
    stu, refusal = _block(facts, "S", claim["student_block"])
    if refusal:
        return refusal
    if stu.context not in ("EXISTS", "NOT EXISTS"):
        return FALSE, "E_str", "%s is not an EXISTS operand (%s)" % (stu.id, stu.context)
    free = facts.binding("S", stu)
    if free is None:
        return UNKNOWN, None, "binding of %s undecided" % stu.id
    if free:
        return FALSE, "E_str", "%s references %s" % (stu.id, ", ".join(sorted(free)))
    return TRUE, "E_str", "%s references nothing outside itself" % stu.id


def _extraneous_join(claim, facts: _Facts) -> Verdict:
    stu, refusal = _block(facts, "S", claim["student_block"])
    if refusal:
        return refusal
    named = unquote(str(claim["table"]))
    tables = {t for a, t in stu.tables if named in (a, t)}
    if not tables:
        return FALSE, "E_str", "%s does not join %s" % (stu.id, named)
    # Judged against the corresponding reference block (S_k against R_k): a
    # table the reference needs inside a subquery is still extraneous when
    # the student also joins it into the outer block.
    ref, refusal = _block(facts, "R", "R" + stu.id[1:])
    if refusal:
        return UNKNOWN, None, "no reference block corresponds to %s" % stu.id
    used = tables & {t for _a, t in ref.tables}
    if used:
        return FALSE, "E_str", "%s also uses %s" % (ref.id, ", ".join(sorted(used)))
    return TRUE, "E_str", "%s joins %s, which %s does not" % (stu.id, named, ref.id)


def _norm_join(kind: Any) -> str:
    words = [w for w in str(kind).upper().split() if w not in ("JOIN", "OUTER")]
    return words[0] if words else "INNER"


def _join_type_difference(claim, facts: _Facts) -> Verdict:
    stu_blocks, ref_blocks = facts.blocks("S"), facts.blocks("R")
    if stu_blocks is None or ref_blocks is None:
        return UNKNOWN, None, "queries could not be split into blocks"
    s, r = _norm_join(claim["student_join"]), _norm_join(claim["reference_join"])
    s_kinds = {k for b in stu_blocks for k in b.joins}
    r_kinds = {k for b in ref_blocks for k in b.joins}
    if s == r:
        return FALSE, "E_str", "both name a %s join" % s
    if s not in s_kinds or r not in r_kinds:
        return FALSE, "E_str", "student joins %s, reference joins %s" % (
            sorted(s_kinds) or "none", sorted(r_kinds) or "none")
    return TRUE, "E_str", "student %s join where the reference has %s" % (s, r)


def _grouping_clause_present(claim, facts: _Facts) -> Verdict:
    side = _side_of(claim["block"])
    if side is None:
        return FALSE, "E_str", "there is no block %s" % claim["block"]
    block, refusal = _block(facts, side, claim["block"])
    if refusal:
        return refusal
    present = claim["present"]
    if isinstance(present, str) and present.lower() in ("true", "false"):
        present = present.lower() == "true"
    if not isinstance(present, bool):
        return UNKNOWN, None, "present must be true or false"
    has = "has" if block.has_group_by else "has no"
    verdict = TRUE if block.has_group_by == present else FALSE
    return verdict, "E_str", "%s %s GROUP BY" % (block.id, has)


def _universal_coverage(claim, facts: _Facts) -> Verdict:
    intent = facts.ctx.task_intent
    if intent is None:
        return UNKNOWN, None, "the task carries no intent annotation"
    if intent == UNIVERSAL_COVERAGE:
        return TRUE, "E_str", "the task is annotated %s" % UNIVERSAL_COVERAGE
    return FALSE, "E_str", "the task is annotated %s" % intent


def _divisor_element_missing(claim, facts: _Facts) -> Verdict:
    bundle = facts.ctx.bundle
    if bundle is None:
        return UNKNOWN, None, "no provenance in the bundle"
    wanted = str(claim["tuple"]).strip(" ()").lower()
    for item in bundle.E_prov:
        content = item.content if item.kind == "tuple_witness" else {}
        if wanted not in {str(content.get(k, "")).lower() for k in ("student", "name")}:
            continue
        missing = {str(m).lower() for m in content.get("missing_courses") or []}
        if str(claim["missing_element"]).lower() in missing:
            return TRUE, "E_prov", "%s witnesses the missing element" % item.id
        return FALSE, "E_prov", "%s lists %s as missing" % (item.id, sorted(missing))
    return UNKNOWN, None, "no provenance witness for %s" % claim["tuple"]


def _instance_verdict(instance_id: Any, facts: _Facts) -> Tuple[Verdict, Optional[Observation]]:
    instance = facts.instance(instance_id)
    if instance is None:
        return (FALSE, "E_str", "no instance %s exists" % instance_id), None
    obs = facts.observe(instance)
    if not obs.valid:
        return (FALSE, "E_cex", "%s is not constraint-valid: %s" % (instance.id, obs.error)), obs
    if obs.diverges is None:
        return (UNKNOWN, None, "%s unobservable: %s" % (instance.id, obs.error)), obs
    if not obs.diverges:
        return (FALSE, facts.rung_of(instance), "the queries agree on %s" % instance.id), obs
    return (TRUE, facts.rung_of(instance), "the queries diverge on %s" % instance.id), obs


def _instance_discriminates(claim, facts: _Facts) -> Verdict:
    return _instance_verdict(claim["instance"], facts)[0]


def _unmatched_key_counterexample(claim, facts: _Facts) -> Verdict:
    verdict, obs = _instance_verdict(claim["instance"], facts)
    if verdict[0] != TRUE:
        return verdict
    key = str(claim["unmatched_key"]).lower()
    rows = obs.comparison.get("missing_rows", []) + obs.comparison.get("extra_rows", [])
    if any(key == str(v).lower() for row in rows for v in row.values()):
        return TRUE, verdict[1], "%s diverges on key %s" % (claim["instance"], key)
    return UNKNOWN, None, "divergent rows on %s do not show key %s" % (claim["instance"], key)


def _repair_eliminates_divergence(claim, facts: _Facts) -> Verdict:
    edit = replace_anywhere(facts.blocks("S"), claim["student_predicate"],
                            claim["reference_predicate"])
    result = _check_edit(edit, facts)
    return result.verdict, result.rung, result.reason


VERIFIERS: Mapping[str, Callable[[Dict[str, Any], _Facts], Verdict]] = {
    "binding_deficit": _binding_deficit,
    "divisor_element_missing": _divisor_element_missing,
    "repair_eliminates_divergence": _repair_eliminates_divergence,
    "join_type_difference": _join_type_difference,
    "unmatched_key_counterexample": _unmatched_key_counterexample,
    "task_expresses_universal_coverage": _universal_coverage,
    "grouping_clause_present": _grouping_clause_present,
    "uncorrelated_existential": _uncorrelated_existential,
    "instance_discriminates": _instance_discriminates,
    "extraneous_join": _extraneous_join,
}


# ── repair verification ──────────────────────────────────────────────────────

def _check_edit(edit: RepairEdit, facts: _Facts) -> RepairResult:
    if edit.status != OK:
        verdict = FALSE if edit.status == FALSE_EDIT else UNKNOWN
        return RepairResult(verdict, "E_str" if verdict == FALSE else None,
                            edit.local, edit.reason)
    error = compiles(facts.conn, edit.sql)
    if error is not None:
        return RepairResult(FALSE, "E_str", True,
                            "repaired query does not compile: %s" % error, edit.sql)
    return _run_repair(edit.sql, facts)


def _run_repair(repaired: str, facts: _Facts) -> RepairResult:
    """Remove every observed divergence, introduce none (Sec. 5.3)."""
    removed, unobservable = [], []
    for instance in facts.instances:
        before = facts.observe(instance)
        after = observe(instance, facts.ctx.reference_sql, repaired)
        if before.diverges is None or after.diverges is None:
            unobservable.append(instance.id)
        elif after.diverges:
            what = "remains" if before.diverges else "is introduced"
            return RepairResult(FALSE, facts.rung_of(instance), True,
                                "a divergence %s on %s" % (what, instance.id), repaired)
        elif before.diverges:
            removed.append(instance)
    if unobservable:
        return RepairResult(UNKNOWN, None, True,
                            "unobservable on %s" % ", ".join(unobservable), repaired)
    if not removed:
        return RepairResult(UNKNOWN, None, True,
                            "no observed divergence for the repair to remove", repaired)
    refuted = _refute_repair(repaired, facts) or _uninformative(repaired, facts)
    if refuted:
        return refuted
    rung = max((facts.rung_of(i) for i in removed), key=RUNGS.index)
    return RepairResult(TRUE, rung, True, "removes the divergence on %s"
                        % ", ".join(i.id for i in removed), repaired)


def _refute_repair(repaired: str, facts: _Facts) -> Optional[RepairResult]:
    """Search for an instance on which the repaired query still differs.

    Removing the observed divergence is necessary, not sufficient (Sec. 7.4):
    a repair can agree with the reference on every shipped instance by
    accident. A constructed, constraint-valid instance that separates them is
    a verified conflict, so finding one makes the repair FALSE. Not finding
    one proves nothing and changes nothing.

    Tables the repaired query reads and the reference does not are tried
    empty first: a repair that keeps such a table as a cross join survives
    every single-row mutation.
    """
    base, reference = facts.ctx.instances[0], facts.ctx.reference_sql
    instance = next((i for i in emptied_table_instances(base, reference, repaired)
                     if _separates(observe(i, reference, repaired))), None)
    if instance is None:
        found = generate_counterexample(base, reference, repaired)
        instance = found[0] if found else None
    if instance is None:
        return None
    return RepairResult(FALSE, "E_cex", True, "repaired query still differs from the "
                        "reference on a constructed instance (%s)"
                        % instance.mutations[-1].description, repaired)


def _separates(obs: Observation) -> bool:
    return obs.valid and bool(obs.diverges)


def _reference_rows(obs: Observation) -> int:
    return int(obs.comparison.get("base_count") or 0)


def _uninformative(repaired: str, facts: _Facts) -> Optional[RepairResult]:
    """UNKNOWN when agreeing with the reference shows nothing.

    If the reference returns no rows on every instance observed, a repair that
    returns nothing everywhere -- `HAVING COUNT(*) < 1`, say -- agrees with it
    on all of them. So a reference that is empty everywhere needs one more
    instance, constructed so the reference returns rows, before agreement with
    it counts. If the repaired query differs there, the repair is FALSE; if no
    such instance can be built, nothing has been shown and the verdict is
    UNKNOWN, which Eq. (5) turns into abstention.
    """
    seen = [facts.observe(i) for i in facts.instances]
    if any(o.valid and _reference_rows(o) > 0 for o in seen):
        return None
    found = find_instance(facts.ctx.instances[0], facts.ctx.reference_sql, repaired,
                          lambda o: o.diverges is not None and _reference_rows(o) > 0)
    if found is None:
        return RepairResult(UNKNOWN, None, True,
                            "the reference returns no rows on any instance, so "
                            "agreeing with it shows nothing", repaired)
    instance, obs = found
    if obs.diverges:
        return RepairResult(FALSE, "E_cex", True, "repaired query differs from the "
                            "reference once it returns rows (%s)"
                            % instance.mutations[-1].description, repaired)
    return None


# ── the stage ────────────────────────────────────────────────────────────────

def _seek_counterexample(facts: _Facts, mode: str) -> Tuple[EvidenceItem, ...]:
    if mode == "never":
        return ()
    if mode == "if_needed" and any(facts.observe(i).diverges for i in facts.ctx.instances):
        return ()
    found = generate_counterexample(facts.ctx.instances[0], facts.ctx.reference_sql,
                                    facts.ctx.student_sql)
    if not found:
        return ()
    instance, obs = found
    facts.add(instance, obs)
    return (EvidenceItem(instance.id, "generated_instance",
                         {"instance": instance.to_dict(), "comparison": obs.comparison}),)


def verify(hypothesis, ctx: VerificationContext,
           generate: str = "if_needed") -> VerificationReport:
    """Check every claim and the repair of one hypothesis.

    `generate` controls counterexample generation: "if_needed" searches only
    when no shipped instance already separates the queries, "always" searches
    regardless (to reach the E_cex rung), "never" uses shipped instances only.
    """
    if generate not in GENERATE_MODES:
        raise ValueError("generate must be one of %s" % ", ".join(GENERATE_MODES))
    if not ctx.instances:
        raise ValueError("verification needs at least one instance")
    facts = _Facts(ctx)
    try:
        counterexamples = _seek_counterexample(facts, generate)
        claims = tuple(ClaimResult(i, c["type"], *VERIFIERS[c["type"]](c, facts))
                       for i, c in enumerate(hypothesis.claims))
        repair = None
        if hypothesis.repair:
            edit = REPAIRERS[hypothesis.repair["type"]](facts.blocks("S"), hypothesis.repair)
            repair = _check_edit(edit, facts)
        return VerificationReport(claims, repair, counterexamples)
    finally:
        facts.close()
