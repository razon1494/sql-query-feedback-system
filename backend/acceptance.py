"""Phase 1.5 -- the acceptance rule, Eq. (5), and the decision procedure.

    A(h, E) = REJECT   if some required claim is verified FALSE
              ACCEPT   if E |= h and sigma(h, E) >= tau_M
              ABSTAIN  otherwise

Stage 3 (`verification.py`) says what each claim and repair is worth; this
module turns that into an outcome. Three commitments from the draft shape it:

1. *The reject clause is evaluated first.* Any verified-false claim or repair
   rejects, whatever else is supported.
2. *Acceptance is governed entirely by independently computed support.* The
   model's confidence c and recommendation a never enter `decide`. They are
   used only in `decide_all`, to order the queue and to decide whether a
   costly probe is worth running -- "triage only", in the draft's words.
3. *Rejections are permanent* (Theorem 3). A rejected hypothesis is never
   re-verified with more evidence; only abstentions are probed.

Where the draft leaves a choice open, the choice made here is the stricter
one, and it is stated where it is made:

* sigma is the highest rung reached by the evidence that discharges a label's
  obligations; tau_m is that label's minimum rung.
* Independent support per label (Sec. 8.2): in a multi-label hypothesis no
  single claim may discharge obligations of two labels.
* Discriminating repair (Sec. 7.4) is checked against *every* competing
  candidate that has a repair, rather than "the most plausible" one -- picking
  the most plausible would let model confidence into acceptance. A competitor
  whose repair is UNKNOWN has not been shown to fail, so it is not beaten.
  With no competitor at all, the repair supports only a candidate cause and
  the label is downgraded to an `Other-` label.
* A label with no checkable obligation in the claim registry has no LLM
  acceptance path of its own. That covers labels the deterministic core
  already owns (grouping, HAVING/WHERE, set operations, ...), and
  NULL_SAFETY_ERROR, whose obligation -- a NULL-bearing instance showing an
  UNKNOWN-induced divergence -- no registered claim type can state. Since
  amendment 2 (2026-12-17) such a label is not withheld outright: if its
  verified local repair discriminates, the repair is released under
  Other-Candidate-Cause, and the unchecked label is never shown.
"""
from dataclasses import dataclass, field
from itertools import product
from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

from backend.hypothesis import (
    DETERMINISTIC_TO_LABEL, LABELS, UNCERTAIN, is_residual_label,
)
from backend.verification import FALSE, RUNGS, TRUE, VerificationReport, verify

ACCEPT, ABSTAIN, REJECT = "ACCEPT", "ABSTAIN", "REJECT"
DOWNGRADED_LABEL = "Other-Candidate-Cause"
PROBE_MIN_CONFIDENCE = 0.5       # c gates the cost of a probe, never an outcome
REPAIR_ITEM = "repair"           # the hypothesis's own repair, as a support item
REPAIR_CLAIM = "repair_eliminates_divergence"


# ══════════════════════════════════════════════════════════════════════
#  Contracts: the obligations each label must discharge (Table 3)
# ══════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class Obligation:
    name: str
    claim_types: FrozenSet[str]
    # "no": a repair cannot discharge it. "evidence": a verified repair counts
    # as evidence of divergence (it removed one). "attribution": a verified
    # repair counts only if it discriminates (Sec. 7.4).
    repair: str = "no"


@dataclass(frozen=True)
class Contract:
    obligations: Tuple[Obligation, ...]
    min_rung: str
    source: str


BINDING = Obligation("binding deficit",
                     frozenset({"binding_deficit", "uncorrelated_existential"}))
DIVERGENCE = Obligation("observed divergence",
                        frozenset({"instance_discriminates", "unmatched_key_counterexample"}),
                        repair="evidence")
ATTRIBUTION = Obligation("discriminating repair", frozenset({REPAIR_CLAIM}),
                         repair="attribution")

_CONTRACTS: Dict[str, Optional[Contract]] = {
    "CORRELATION_ERROR": Contract(
        (BINDING, DIVERGENCE), "E_str",
        "Sec. 3.2: a verified binding deficit, not merely output divergence; "
        "a structural binding deficit may be acceptable at E_str"),
    "QUANTIFICATION_ERROR": Contract(
        (Obligation("universal intent", frozenset({"task_expresses_universal_coverage"})),
         Obligation("partial-match witness",
                    frozenset({"divisor_element_missing", "instance_discriminates"}))),
        "E_prov",
        "Sec. 3.2 and Table 3: universal intent plus a provenance witness or "
        "division counterexample"),
    "JOIN_TYPE_CONFUSION": Contract(
        (Obligation("join-type difference", frozenset({"join_type_difference"})),
         Obligation("unmatched-key instance", frozenset({"unmatched_key_counterexample"}))),
        "E_cex",
        "Sec. 3.2 and Table 3: a join-type difference plus an unmatched-key counterexample"),
    "MISSING_OR_WEAKENED_PREDICATE": Contract(
        (ATTRIBUTION,), "E_exe",
        "Table 3: a repair that restores the restriction on discriminating instances"),
    "MISSING_JOIN_CONDITION": Contract(
        (ATTRIBUTION,), "E_exe",
        "Table 3: a repair that removes only the unsupported combinations"),
    # Sec. 8.1: "acceptance requires a generated instance containing a
    # three-credit course and a verified divergence".
    "Other-Predicate-Boundary": Contract((ATTRIBUTION, DIVERGENCE), "E_cex", "Sec. 8.1"),
    "Other-Extraneous-Join": Contract(
        (Obligation("extraneous join", frozenset({"extraneous_join"})), ATTRIBUTION),
        "E_exe", "Sec. 9, family F3c"),
}
_RESIDUAL_DEFAULT = Contract((ATTRIBUTION,), "E_exe",
                             "Sec. 7.4: a residual label rests on a local, discriminating repair")

# Every vocabulary label has an entry; None means no LLM acceptance path.
CONTRACTS: Mapping[str, Optional[Contract]] = {
    **{label: None for label in LABELS}, **_CONTRACTS}


def contract_for(label: str) -> Optional[Contract]:
    if label in CONTRACTS:
        return CONTRACTS[label]
    return _RESIDUAL_DEFAULT if is_residual_label(label) else None


def residual_rules() -> List[Tuple[str, Contract]]:
    """Every Other- label with a rule of its own, then the default for the rest.

    Read by the prompt (amendment 2), so the model is shown exactly the
    residual labels that can be accepted and what each needs."""
    named = sorted((label, c) for label, c in _CONTRACTS.items() if is_residual_label(label))
    return named + [("any other Other- label", _RESIDUAL_DEFAULT)]


def label_rules() -> List[Tuple[str, Contract]]:
    """Every label that can be accepted under its own name, with its contract:
    vocabulary labels in vocabulary order, then the residual rules.

    Read by the prompt (amendment 3, 2026-12-18). Amendment 2 showed only the
    residual rules, and in the run that followed the model never proposed
    CORRELATION_ERROR on F3a: nothing told it what that label needs."""
    named = [(label, CONTRACTS[label]) for label in LABELS if CONTRACTS.get(label)]
    return named + residual_rules()


def unowned_labels() -> List[str]:
    """Vocabulary labels with no contract, which amendment 2 releases only as
    a candidate cause. UNCERTAIN is a declaration, not a diagnosis."""
    return [label for label in LABELS if CONTRACTS[label] is None and label != UNCERTAIN]


# Amendment 2 (2026-12-17): a vocabulary label with no checkable obligation no
# longer abstains outright. Its verified local repair is still worth showing a
# student, but the label itself was never checked, so the repair is released
# only under Other-Candidate-Cause, whatever it discriminates against.
_UNOWNED_FALLBACK = Contract(
    (ATTRIBUTION,), "E_exe",
    "Amendment 2: a label with no acceptance path is released only as a candidate "
    "cause, on a verified local repair")


def acceptance_path(label: str) -> Tuple[Optional[Contract], bool]:
    """(contract, candidate_only) for a model-proposed label.

    candidate_only is True when the label has no contract of its own and may
    be accepted only through the amendment-2 fallback, as a candidate cause."""
    contract = contract_for(label)
    if contract is None and label in CONTRACTS:
        return _UNOWNED_FALLBACK, True
    return contract, False


# ══════════════════════════════════════════════════════════════════════
#  Decisions
# ══════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class Decision:
    outcome: str
    proposed: Tuple[str, ...]                  # the labels the model proposed
    labels: Tuple[str, ...] = ()               # the labels released; empty unless ACCEPT
    sigma: Optional[str] = None
    downgraded: bool = False
    reasons: Tuple[str, ...] = ()
    report: Optional[VerificationReport] = field(default=None, compare=False)

    def to_dict(self) -> Dict[str, Any]:
        return {"outcome": self.outcome, "proposed": list(self.proposed),
                "labels": list(self.labels), "sigma": self.sigma,
                "downgraded": self.downgraded, "reasons": list(self.reasons),
                "report": self.report.to_dict() if self.report else None}


def _rank(rung: Optional[str]) -> int:
    return RUNGS.index(rung) if rung in RUNGS else -1


def _proposes_repair(hypothesis) -> bool:
    return hypothesis.repair is not None or any(c["type"] == REPAIR_CLAIM
                                                for c in hypothesis.claims)


def _repair_verdicts(report: VerificationReport) -> List[str]:
    verdicts = [c.verdict for c in report.claims if c.type == REPAIR_CLAIM]
    if report.repair is not None:
        verdicts.append(report.repair.verdict)
    return verdicts


def _discrimination(hypothesis, competitors) -> str:
    """Sec. 7.4. 'discriminating' when every rival's repair was verified to
    fail; 'tied' when some rival's repair works or was not shown to fail;
    'candidate' when there is no rival repair to compare against."""
    rivals = [r for h, r in competitors
              if set(h.labels) != set(hypothesis.labels) and _proposes_repair(h)]
    if not rivals:
        return "candidate"
    if all(v == FALSE for r in rivals for v in _repair_verdicts(r)):
        return "discriminating"
    return "tied"


def _items_for(obligation: Obligation, report: VerificationReport,
               discrimination: str) -> List[Tuple[str, str]]:
    """(item id, rung) pairs that discharge `obligation`."""
    if obligation.repair == "attribution" and discrimination == "tied":
        return []
    items = [("claim:%d" % c.index, c.rung) for c in report.claims
             if c.verdict == TRUE and c.type in obligation.claim_types]
    repair_ok = report.repair is not None and report.repair.verdict == TRUE
    if repair_ok and obligation.repair in ("evidence", "attribution"):
        items.append((REPAIR_ITEM, report.repair.rung))
    return items


def _label_options(contract: Contract, report: VerificationReport,
                   discrimination: str) -> List[Tuple[FrozenSet[str], str]]:
    """Every way the label's obligations can be discharged at or above tau.

    Within one label an item may serve two obligations; across labels it may
    not (`_assign`)."""
    per_obligation = [_items_for(o, report, discrimination) for o in contract.obligations]
    options = []
    for choice in product(*per_obligation):
        sigma = max((rung for _id, rung in choice), key=_rank)
        if _rank(sigma) >= _rank(contract.min_rung):
            options.append((frozenset(i for i, _r in choice), sigma))
    return options


def _assign(options: List[List[Tuple[FrozenSet[str], str]]], used=frozenset()):
    """A choice per label with no item shared across labels, or None."""
    if not options:
        return []
    for items, sigma in options[0]:
        if items & used:
            continue
        rest = _assign(options[1:], used | items)
        if rest is not None:
            return [(items, sigma)] + rest
    return None


def decide(hypothesis, report: VerificationReport,
           competitors: Sequence[Tuple[Any, VerificationReport]] = ()) -> Decision:
    """Eq. (5) for one hypothesis. Reads no confidence and no recommendation."""
    proposed = tuple(hypothesis.labels)

    def outcome(kind, reasons):
        return Decision(kind, proposed, reasons=tuple(reasons), report=report)

    if report.conflicts:
        return outcome(REJECT, report.conflicts)
    if proposed == (UNCERTAIN,):
        return outcome(ABSTAIN, ["the model identified no misconception"])

    discrimination = _discrimination(hypothesis, competitors)
    options = []
    for label in proposed:
        contract, candidate_only = acceptance_path(label)
        if contract is None:
            return outcome(ABSTAIN, ["%s has no acceptance path for a model-proposed "
                                     "label" % label])
        label_options = _label_options(contract, report, discrimination)
        if not label_options:
            if candidate_only:
                return outcome(ABSTAIN, ["%s has no acceptance path for a model-proposed "
                                         "label, and no verified repair to release as a "
                                         "candidate cause" % label])
            return outcome(ABSTAIN, ["%s: obligations not discharged at %s or above "
                                     "(repair %s)" % (label, contract.min_rung, discrimination)])
        options.append(label_options)

    chosen = _assign(options)
    if chosen is None:
        return outcome(ABSTAIN, ["the labels share their only support; each needs its own"])
    return _accepted(report, chosen, discrimination, proposed)


def _released_as(label: str, items: FrozenSet[str], report: VerificationReport,
                 discrimination: str) -> str:
    """The label actually shown: the proposed one, or the candidate-cause label."""
    contract, candidate_only = acceptance_path(label)
    if candidate_only:
        return DOWNGRADED_LABEL
    attributed = _rests_on_repair(items, report) and ATTRIBUTION in contract.obligations
    if attributed and discrimination == "candidate" and not is_residual_label(label):
        return DOWNGRADED_LABEL
    return label


def _rests_on_repair(items: FrozenSet[str], report: VerificationReport) -> bool:
    """True when a repair discharges the label: the repair field, or the same
    edit stated as a repair_eliminates_divergence claim."""
    claim_types = {"claim:%d" % c.index: c.type for c in report.claims}
    return any(i == REPAIR_ITEM or claim_types.get(i) == REPAIR_CLAIM for i in items)


def _accepted(report, chosen, discrimination, proposed) -> Decision:
    released, notes = [], []
    for label, (items, _sigma) in zip(proposed, chosen):
        shown = _released_as(label, items, report, discrimination)
        if shown != label:
            notes.append("%s has no acceptance path of its own: released as a candidate "
                         "cause" % label if acceptance_path(label)[1] else
                         "no competing hypothesis to discriminate against: "
                         "released as a candidate cause")
        if shown not in released:
            released.append(shown)
    sigma = min((s for _i, s in chosen), key=_rank)
    reasons = ["%s supported by %s" % (lab, ", ".join(sorted(items)))
               for lab, (items, _s) in zip(proposed, chosen)] + notes
    downgraded = bool(notes)
    return Decision(ACCEPT, proposed, tuple(released), sigma, downgraded,
                    tuple(reasons), report)


# ══════════════════════════════════════════════════════════════════════
#  The procedure (Algorithm 1, from LLMPropose onward)
# ══════════════════════════════════════════════════════════════════════

def _decide_each(ranked, reports) -> List[Decision]:
    return [decide(h, reports[i],
                   [(ranked[j], reports[j]) for j in range(len(ranked)) if j != i])
            for i, h in enumerate(ranked)]


def decide_all(hypotheses: Iterable, ctx, verify_fn=verify,
               probe_min_confidence: float = PROBE_MIN_CONFIDENCE) -> List[Decision]:
    """Verify and decide every candidate, probing abstentions worth the cost.

    Candidates are ranked by model confidence (triage). An abstention is
    re-verified with counterexample generation forced on only when the model's
    confidence clears `probe_min_confidence` -- c decides whether to *spend*,
    never what to conclude. A rejection is never re-verified.
    """
    ranked = sorted(hypotheses, key=lambda h: -h.confidence)
    reports = [verify_fn(h, ctx) for h in ranked]
    decisions = _decide_each(ranked, reports)
    probed = False
    for i, (h, d) in enumerate(zip(ranked, decisions)):
        if d.outcome == ABSTAIN and h.confidence >= probe_min_confidence:
            reports[i] = verify_fn(h, ctx, generate="always")
            probed = True
    return _decide_each(ranked, reports) if probed else decisions


def hybrid_output(deterministic_keys: Iterable[str],
                  decisions: Iterable[Decision]) -> Tuple[str, ...]:
    """Y = D union H (Definition 4). Every deterministic diagnosis is kept,
    which is Theorem 1; accepted model labels are appended after them."""
    out: List[str] = []
    for key in deterministic_keys:
        if key not in DETERMINISTIC_TO_LABEL:
            raise ValueError("deterministic detector %r has no vocabulary element; "
                             "Theorem 1 cannot hold for it" % key)
        if DETERMINISTIC_TO_LABEL[key] not in out:
            out.append(DETERMINISTIC_TO_LABEL[key])
    for decision in decisions:
        if decision.outcome == ACCEPT:
            out.extend(label for label in decision.labels if label not in out)
    return tuple(out)
