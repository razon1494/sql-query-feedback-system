"""Query blocks and bindings: the structural facts Stage 3 verifies.

A hypothesis names query blocks -- Listing 1's `"student_block": "S2"` -- so a
verifier needs a numbering both sides agree on. Blocks are numbered in textual
preorder: the whole query is S1 (R1 for the reference), and each parenthesised
SELECT is the next number in the order its opening parenthesis appears.

Binding facts are decided by two independent procedures:

* `free_aliases` reads the text, resolving each column reference at the nearest
  enclosing scope that can bind it, with the schema to place unqualified
  columns. It returns None whenever a name cannot be placed with certainty.
* `engine_free_references` asks SQLite's own binder, by compiling the block on
  its own: a block that references nothing outside itself compiles; one that
  does fails with "no such column".

The draft puts "structural presence/absence" in the trusted computing base,
decided "by the parser over its recognized grammar". The parser here is
regex-level, so its grammar is narrower than SQL's; the verifier only asserts a
binding fact when both procedures agree, and that agreement is what makes the
claim defensible. When they disagree the answer is UNKNOWN, never a guess.
"""
import re
import sqlite3
from dataclasses import dataclass
from typing import Dict, FrozenSet, List, Mapping, Optional, Set, Tuple

PLACEHOLDER = "__BLK_{}__"
_PLACEHOLDER_RE = re.compile(r"\(\s*__BLK_(\w+?)__\s*\)")
_BLOCK_OPEN_RE = re.compile(r"\(\s*SELECT\b", re.IGNORECASE)
_FROM_END_RE = re.compile(
    r"\b(WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|WINDOW|UNION|INTERSECT|EXCEPT)\b",
    re.IGNORECASE)
_JOIN_RE = re.compile(
    r"\b(?:NATURAL\s+)?(?:(LEFT|RIGHT|FULL)(?:\s+OUTER)?\s+|(INNER)\s+|(CROSS)\s+)?JOIN\b",
    re.IGNORECASE)
_ON_RE = re.compile(r"\b(ON|USING)\b", re.IGNORECASE)
_IDENT = r'(?:[A-Za-z_]\w*|"[^"]+"|\[[^\]]+\]|`[^`]+`)'
_QUALIFIED_RE = re.compile(r"(?<![\w.])(%s)\s*\.\s*(%s)" % (_IDENT, _IDENT))
_BARE_RE = re.compile(r"(?<![\w.\"\]`])(%s)(?!\s*[.(])" % _IDENT)
_AS_ALIAS_RE = re.compile(r"\bAS\s+(%s)" % _IDENT, re.IGNORECASE)

KEYWORDS = frozenset("""
    select from where and or not exists in is null as on join left right inner
    outer full cross natural group by having order asc desc limit offset
    distinct all union intersect except case when then else end between like
    glob escape using cast true false collate nocase rowid with recursive
    values filter over partition window rows range current row preceding
    following unbounded integer text real numeric blob
""".split())


class BlockError(ValueError):
    """The query cannot be split into blocks with certainty."""


@dataclass(frozen=True)
class Block:
    id: str
    parent: Optional[str]
    context: str            # ROOT | EXISTS | NOT EXISTS | IN | NOT IN | SCALAR | FROM
    text: str               # the block's SQL, original spelling
    own_text: str           # text with each nested block replaced by a placeholder
    tables: Tuple[Tuple[str, str], ...]   # (alias, table); a derived table's table is its block id
    joins: Tuple[str, ...]  # INNER | LEFT | RIGHT | FULL | CROSS, explicit JOINs only
    has_group_by: bool


# ── splitting ────────────────────────────────────────────────────────────────

def blank_strings(sql: str) -> str:
    """Same length as `sql`, with the inside of every '...' literal blanked.

    Keywords and parentheses inside a string literal are data, not syntax.
    """
    out = list(sql)
    i, n = 0, len(sql)
    while i < n:
        if sql[i] == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'" and j + 1 < n and sql[j + 1] == "'":
                    out[j] = out[j + 1] = " "
                    j += 2
                    continue
                if sql[j] == "'":
                    break
                out[j] = " "
                j += 1
            if j >= n:
                raise BlockError("unterminated string literal")
            i = j + 1
            continue
        i += 1
    return "".join(out)


def _block_spans(code: str) -> List[Tuple[int, int]]:
    """(open, close) paren offsets of every parenthesised SELECT, in preorder."""
    stack: List[Tuple[int, bool]] = []
    spans: List[Tuple[int, int]] = []
    for i, ch in enumerate(code):
        if ch == "(":
            stack.append((i, bool(_BLOCK_OPEN_RE.match(code, i))))
        elif ch == ")":
            if not stack:
                raise BlockError("unbalanced parentheses: ')' at offset %d" % i)
            start, is_block = stack.pop()
            if is_block:
                spans.append((start, i))
    if stack:
        raise BlockError("unbalanced parentheses: '(' at offset %d never closed"
                         % stack[-1][0])
    return sorted(spans)


def split_blocks(sql: str, prefix: str) -> Tuple[Block, ...]:
    """Every block of `sql`, numbered `<prefix>1`, `<prefix>2`, ... in preorder."""
    sql = sql.strip().rstrip(";").strip()
    code = blank_strings(sql)
    spans = [(-1, len(sql))] + _block_spans(code)
    ids = ["%s%d" % (prefix, k + 1) for k in range(len(spans))]
    parents = [_enclosing(spans, k) for k in range(len(spans))]

    blocks: List[Block] = []
    for k, (start, end) in enumerate(spans):
        children = [c for c in range(len(spans)) if parents[c] == k]
        own = _mask(sql, start + 1, end, [(spans[c], ids[c]) for c in children])
        own_code = blank_strings(own)
        parent = parents[k]
        blocks.append(Block(
            id=ids[k],
            parent=ids[parent] if parent is not None else None,
            context="ROOT" if parent is None else _context(code, start),
            text=sql[start + 1:end].strip(),
            own_text=own.strip(),
            tables=_tables(own_code),
            joins=_joins(own_code),
            has_group_by=bool(re.search(r"\bGROUP\s+BY\b", own_code, re.IGNORECASE)),
        ))
    return _with_from_contexts(tuple(blocks))


def _enclosing(spans: List[Tuple[int, int]], k: int) -> Optional[int]:
    start, end = spans[k]
    best = None
    for j, (s, e) in enumerate(spans):
        if j != k and s < start and end <= e:
            if best is None or s > spans[best][0]:
                best = j
    return best


def _mask(sql: str, lo: int, hi: int, children) -> str:
    parts, cursor = [], lo
    for (start, end), child_id in sorted(children):
        parts.append(sql[cursor:start])
        parts.append("(%s)" % PLACEHOLDER.format(child_id))
        cursor = end + 1
    parts.append(sql[cursor:hi])
    return "".join(parts)


def _context(code: str, open_paren: int) -> str:
    before = code[:open_paren].rstrip().upper()
    for pattern, name in ((r"NOT\s+EXISTS$", "NOT EXISTS"), (r"\bEXISTS$", "EXISTS"),
                          (r"NOT\s+IN$", "NOT IN"), (r"\bIN$", "IN")):
        if re.search(pattern, before):
            return name
    return "SCALAR"


def _with_from_contexts(blocks: Tuple[Block, ...]) -> Tuple[Block, ...]:
    """A block a parent lists among its tables is a derived table."""
    derived = {table for b in blocks for _alias, table in b.tables}
    return tuple(Block(**{**b.__dict__, "context": "FROM"})
                 if b.id in derived and b.parent else b for b in blocks)


def find_block(blocks: Tuple[Block, ...], block_id: str) -> Optional[Block]:
    for block in blocks:
        if block.id.upper() == str(block_id).strip().upper():
            return block
    return None


# ── tables, aliases, joins ───────────────────────────────────────────────────

def _depth0_split(text: str, sep: str) -> List[str]:
    parts, depth, cursor = [], 0, 0
    for i, ch in enumerate(text):
        depth += ch == "("
        depth -= ch == ")"
        if ch == sep and depth == 0:
            parts.append(text[cursor:i])
            cursor = i + 1
    parts.append(text[cursor:])
    return parts


def _from_clauses(own_code: str) -> List[str]:
    """Every top-level FROM clause; a compound query has one per arm."""
    out = []
    for match in re.finditer(r"\bFROM\b", own_code, re.IGNORECASE):
        if _paren_depth(own_code[:match.start()]) != 0:
            continue
        rest = own_code[match.end():]
        end = _FROM_END_RE.search(rest)
        out.append(rest[:end.start()] if end else rest)
    return out


def _paren_depth(text: str) -> int:
    return text.count("(") - text.count(")")


def unquote(name: str) -> str:
    name = name.strip()
    if len(name) >= 2 and name[0] + name[-1] in ('""', "[]", "``"):
        name = name[1:-1]
    return name.lower()


def _tables(own_code: str) -> Tuple[Tuple[str, str], ...]:
    tables: List[Tuple[str, str]] = []
    for clause in _from_clauses(own_code):
        for item in _depth0_split(clause, ","):
            for segment in _JOIN_RE.split(item)[::4]:
                entry = _table_entry(segment or "")
                if entry:
                    tables.append(entry)
    return tuple(tables)


def _table_entry(segment: str) -> Optional[Tuple[str, str]]:
    on = _ON_RE.search(segment)
    head = (segment[:on.start()] if on else segment).strip()
    if not head:
        return None
    placeholder = _PLACEHOLDER_RE.match(head)
    if placeholder:
        table = placeholder.group(1)
        rest = head[placeholder.end():].split()
    else:
        tokens = head.split()
        table, rest = unquote(tokens[0]), tokens[1:]
    rest = [t for t in rest if t.upper() != "AS"]
    alias = unquote(rest[-1]) if rest else table.lower()
    return alias, table


def _joins(own_code: str) -> Tuple[str, ...]:
    kinds = []
    for clause in _from_clauses(own_code):
        for match in _JOIN_RE.finditer(clause):
            side, inner, cross = match.groups()
            kinds.append((side or cross or inner or "INNER").upper())
    return tuple(kinds)


# ── free references: the text procedure ─────────────────────────────────────

def schema_of(conn: sqlite3.Connection) -> Dict[str, FrozenSet[str]]:
    """Lower-cased table name -> lower-cased column names."""
    out: Dict[str, FrozenSet[str]] = {}
    names = conn.execute("SELECT name FROM sqlite_master WHERE type IN "
                         "('table', 'view')").fetchall()
    for (name,) in names:
        cols = conn.execute("PRAGMA table_info([%s])" % name).fetchall()
        out[name.lower()] = frozenset(c[1].lower() for c in cols)
    return out


def _subtree(blocks: Tuple[Block, ...], root_id: str) -> List[Block]:
    ids, out = {root_id}, []
    for block in blocks:                      # preorder: parents precede children
        if block.id == root_id or block.parent in ids:
            ids.add(block.id)
            out.append(block)
    return out


def _scope_chain(blocks: Tuple[Block, ...], block: Block) -> List[Block]:
    chain = [block]
    while chain[-1].parent:
        chain.append(find_block(blocks, chain[-1].parent))
    return chain


def free_aliases(blocks: Tuple[Block, ...], block_id: str,
                 schema: Mapping[str, FrozenSet[str]]) -> Optional[Set[str]]:
    """Aliases defined outside block `block_id` that its subtree references.

    None when some reference cannot be placed with certainty -- an unknown
    table in scope, or a qualifier no enclosing block defines.
    """
    root = find_block(blocks, block_id)
    if root is None:
        return None
    subtree = _subtree(blocks, root.id)
    inside = {b.id for b in subtree}
    free: Set[str] = set()
    for block in subtree:
        found = _free_from(blocks, block, inside, schema)
        if found is None:
            return None
        free |= found
    return free


def _free_from(blocks, block: Block, inside: Set[str], schema) -> Optional[Set[str]]:
    code = _PLACEHOLDER_RE.sub(" ", blank_strings(block.own_text))
    chain = _scope_chain(blocks, block)
    free: Set[str] = set()
    for qualifier, _column in _QUALIFIED_RE.findall(code):
        binder = next((b for b in chain
                       if unquote(qualifier) in {a for a, _t in b.tables}), None)
        if binder is None:
            return None
        if binder.id not in inside:
            free.add(unquote(qualifier))
    declared = {unquote(a) for a in _AS_ALIAS_RE.findall(code)}
    for name in _BARE_RE.findall(_QUALIFIED_RE.sub(" ", code)):
        column = unquote(name)
        if column in KEYWORDS or column in declared:
            continue
        bound = _bind_column(chain, column, schema)
        if bound is None:
            return None
        binder, aliases = bound
        if binder is not None and binder.id not in inside:
            free |= aliases
    return free


def _bind_column(chain: List[Block], column: str, schema):
    """(binding block, aliases) for a bare column; (None, set()) if no table
    in scope has it; None if an unknown table makes that undecidable."""
    for block in chain:
        aliases = {alias for alias, table in block.tables
                   if column in schema.get(table, frozenset())}
        if aliases:
            return block, aliases
        if any(table not in schema for _alias, table in block.tables):
            return None
    return None, set()


# ── free references: the engine procedure ───────────────────────────────────

def compiles(conn: sqlite3.Connection, sql: str) -> Optional[str]:
    """None if SQLite can compile `sql`, otherwise its error message."""
    try:
        conn.execute("EXPLAIN " + sql).fetchall()
        return None
    except sqlite3.Error as exc:
        return str(exc)


def decided_free_aliases(conn: sqlite3.Connection, blocks: Tuple[Block, ...],
                         block_id: str, schema: Mapping[str, FrozenSet[str]]
                         ) -> Optional[Set[str]]:
    """Aliases outside block `block_id` that it references, only when the text
    procedure and SQLite's binder agree; None when either cannot tell or they
    disagree. The verifier's binding claims and the bundle's block listing
    both read this, so the evidence never shows a fact the verifier would not."""
    text = free_aliases(blocks, block_id, schema)
    engine = engine_free_references(conn, blocks, block_id)
    if text is None or engine is None or engine != bool(text):
        return None
    return text


def engine_free_references(conn: sqlite3.Connection, blocks: Tuple[Block, ...],
                           block_id: str) -> Optional[bool]:
    """Does the block reference anything outside itself, per SQLite's binder?

    Only meaningful when the whole query compiles: then every name in the
    block resolves somewhere in its scope chain, and the block failing on its
    own with "no such column" means some name resolved outside it. Any other
    failure is not evidence either way.
    """
    block = find_block(blocks, block_id)
    if block is None or compiles(conn, blocks[0].text) is not None:
        return None
    if block.parent is None:
        return False
    error = compiles(conn, block.text)
    if error is None:
        return False
    return True if "no such column" in error.lower() else None
