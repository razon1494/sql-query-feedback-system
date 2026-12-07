"""Applying a typed repair to the student query, under the locality condition.

Sec. 7.4 of the draft admits a repair only if it changes nodes the diagnosis
is permitted to modify (L_m) within an edit bound (b_m), so that "replacing
the student query wholesale with the reference" cannot pass. Here the repair
type *is* the edit: each applier performs exactly one clause-local operation
on one block, and refuses a payload that would smuggle in more -- a predicate
with a top-level AND/OR, or a nested SELECT, is two edits, not one.

An applier returns one of three statuses, mirroring the verifier:
  ok       the edit was made; the result still has to be executed
  false    the edit contradicts the parse (e.g. a predicate the student never
           wrote), or breaks locality
  unknown  the edit is well-formed but cannot be placed with certainty (e.g.
           the predicate occurs twice in the block)
"""
import re
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from backend.sql_blocks import Block, blank_strings, find_block, unquote

OK, FALSE_EDIT, UNKNOWN_EDIT = "ok", "false", "unknown"

_TOKEN_RE = re.compile(r"'(?:[^']|'')*'|\"[^\"]*\"|\[[^\]]*\]|\w+|>=|<=|<>|!=|\S")
_CMP_OPS = re.compile(r"(>=|<=|<>|!=|=|<|>|\bLIKE\b|\bIS\b|\bGLOB\b)", re.IGNORECASE)
_CONNECTIVE = re.compile(r"\b(AND|OR)\b|\bSELECT\b|;", re.IGNORECASE)
_TERMINATOR = re.compile(
    r"\b(GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|WINDOW|UNION|INTERSECT|EXCEPT)\b", re.IGNORECASE)
_JOIN_RE = re.compile(
    r"\s*\b(?:NATURAL\s+)?(?:(?:LEFT|RIGHT|FULL)(?:\s+OUTER)?\s+|INNER\s+|CROSS\s+)?JOIN\b",
    re.IGNORECASE)
_FROM_TAIL = re.compile(
    r"\b(WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|WINDOW|UNION|INTERSECT|EXCEPT)\b",
    re.IGNORECASE)
_PLACEHOLDER_RE = re.compile(r"\(\s*__BLK_(\w+?)__\s*\)")


@dataclass(frozen=True)
class RepairEdit:
    status: str
    sql: Optional[str]
    local: bool
    reason: str


def is_atomic_predicate(text: str) -> bool:
    """One comparison, no connective, no subquery: a single-node edit."""
    code = blank_strings(str(text or ""))
    depth = 0
    for ch in code:                   # a fragment like ") > 1" is not a node
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if depth < 0:
            return False
    return depth == 0 and bool(code.strip()) and not _CONNECTIVE.search(code) \
        and len(_CMP_OPS.findall(code)) == 1


# ── locating text inside a block ─────────────────────────────────────────────

def _depth0(code: str, pattern, start: int = 0) -> Optional[re.Match]:
    for match in pattern.finditer(code, start):
        prefix = code[:match.start()]
        if prefix.count("(") == prefix.count(")"):
            return match
    return None


def _token_spans(text: str) -> List[Tuple[str, int, int]]:
    code = blank_strings(text)
    out = []
    for m in _TOKEN_RE.finditer(code):
        token = text[m.start():m.end()]
        out.append((token if token.startswith("'") else token.lower(), m.start(), m.end()))
    return out


def _occurrences(haystack: str, needle: str) -> List[Tuple[int, int]]:
    """Spans of `needle` in `haystack`, compared token by token: spacing and
    keyword case do not matter, string literals do."""
    hay = _token_spans(haystack)
    want = [t for t, _s, _e in _token_spans(needle)]
    if not want:
        return []
    return [(hay[i][1], hay[i + len(want) - 1][2])
            for i in range(len(hay) - len(want) + 1)
            if [t for t, _s, _e in hay[i:i + len(want)]] == want]


# ── rebuilding the query around an edited block ──────────────────────────────

def _expand(own_text: str, blocks: Tuple[Block, ...]) -> str:
    def child(match: re.Match) -> str:
        return "(%s)" % find_block(blocks, match.group(1)).text
    return _PLACEHOLDER_RE.sub(child, own_text)


def _rewrite(blocks: Tuple[Block, ...], block: Block, new_own: str) -> RepairEdit:
    new_text = _expand(new_own, blocks)
    root = blocks[0].text
    if block.parent is None:
        return RepairEdit(OK, new_text, True, "edited the outer block")
    if root.count(block.text) != 1:
        return RepairEdit(UNKNOWN_EDIT, None, True,
                          "block %s's text is not unique in the query" % block.id)
    return RepairEdit(OK, root.replace(block.text, new_text), True,
                      "edited block %s" % block.id)


# ── the appliers ─────────────────────────────────────────────────────────────

def _target(blocks, repair) -> Tuple[Optional[Block], Optional[RepairEdit]]:
    if blocks is None:
        return None, RepairEdit(UNKNOWN_EDIT, None, True, "student query not split into blocks")
    block = find_block(blocks, repair.get("target_block"))
    if block is None:
        return None, RepairEdit(FALSE_EDIT, None, True,
                                "no block %s in the student query" % repair.get("target_block"))
    return block, None


def add_correlation(blocks, repair) -> RepairEdit:
    block, refusal = _target(blocks, repair)
    if refusal:
        return refusal
    predicate = str(repair.get("candidate_predicate", "")).strip()
    if not is_atomic_predicate(predicate):
        return RepairEdit(FALSE_EDIT, None, False,
                          "candidate predicate is not a single comparison")
    own, code = block.own_text, blank_strings(block.own_text)
    where = _depth0(code, re.compile(r"\bWHERE\b", re.IGNORECASE))
    if where:
        end_match = _depth0(code, _TERMINATOR, where.end())
        end = end_match.start() if end_match else len(own)
        condition = own[where.end():end].strip()
        new_own = "%s %s AND (%s) %s" % (own[:where.end()], predicate, condition, own[end:])
    else:
        end_match = _depth0(code, _TERMINATOR)
        end = end_match.start() if end_match else len(own)
        new_own = "%s WHERE %s %s" % (own[:end].rstrip(), predicate, own[end:])
    return _rewrite(blocks, block, new_own.strip())


def replace_predicate(blocks, repair) -> RepairEdit:
    block, refusal = _target(blocks, repair)
    if refusal:
        return refusal
    old = str(repair.get("student_predicate", ""))
    new = str(repair.get("candidate_predicate", ""))
    if not (is_atomic_predicate(old) and is_atomic_predicate(new)):
        return RepairEdit(FALSE_EDIT, None, False,
                          "a predicate replacement must swap one comparison for one")
    spans = _occurrences(block.own_text, old)
    if not spans:
        return RepairEdit(FALSE_EDIT, None, True,
                          "block %s contains no predicate %r" % (block.id, old))
    if len(spans) > 1:
        return RepairEdit(UNKNOWN_EDIT, None, True,
                          "predicate %r occurs %d times in block %s" % (old, len(spans), block.id))
    start, end = spans[0]
    return _rewrite(blocks, block, block.own_text[:start] + new + block.own_text[end:])


def remove_join(blocks, repair) -> RepairEdit:
    block, refusal = _target(blocks, repair)
    if refusal:
        return refusal
    table = unquote(str(repair.get("table", "")))
    own, code = block.own_text, blank_strings(block.own_text)
    joins = [m for m in _JOIN_RE.finditer(code)
             if code[:m.start()].count("(") == code[:m.start()].count(")")]
    for k, match in enumerate(joins):
        head = code[match.end():].split()
        if not head or unquote(head[0]) != table:
            continue
        tail = joins[k + 1].start() if k + 1 < len(joins) else None
        if tail is None:
            stop = _depth0(code, _FROM_TAIL, match.end())
            tail = stop.start() if stop else len(own)
        new_own = (own[:match.start()] + " " + own[tail:]).strip()
        return _rewrite(blocks, block, re.sub(r"\s{2,}", " ", new_own))
    return RepairEdit(UNKNOWN_EDIT, None, True,
                      "no explicit JOIN of %s in block %s (a comma join or the "
                      "leading table cannot be removed clause-locally)" % (table, block.id))


REPAIRERS: Dict[str, Callable] = {
    "add_correlation": add_correlation,
    "replace_predicate": replace_predicate,
    "remove_join": remove_join,
}


def replace_anywhere(blocks, old: str, new: str) -> RepairEdit:
    """For the repair_eliminates_divergence claim, which names no block."""
    if blocks is None:
        return RepairEdit(UNKNOWN_EDIT, None, True, "student query not split into blocks")
    holders = [b for b in blocks if _occurrences(b.own_text, old)]
    if not holders:
        return RepairEdit(FALSE_EDIT, None, True, "the student query contains no %r" % old)
    if len(holders) > 1:
        return RepairEdit(UNKNOWN_EDIT, None, True, "%r occurs in several blocks" % old)
    return replace_predicate(blocks, {"target_block": holders[0].id,
                                      "student_predicate": old, "candidate_predicate": new})
