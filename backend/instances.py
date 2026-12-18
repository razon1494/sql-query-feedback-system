"""Executable instances and counterexample generation (Stage 3, Phase 1.4).

Two of the four claim types in the draft's trusted computing base are decided
here:

* *Observed divergence* -- "q_s and q_r produce different multisets on D_i".
* *Counterexample discrimination* -- "D* is constraint-valid and q_s, q_r
  diverge on it".

Both are sound only if the sandbox never asserts what it did not observe, so
three outcomes are kept apart: diverges, agrees, and **unknown**. A query that
fails, runs past its step budget, or returns more rows than the observation
cap yields unknown -- a truncated pair of results proves nothing in either
direction, and a timeout is not evidence.

An instance is a shipped database plus an ordered list of mutations, applied
to an in-memory copy. That makes a generated counterexample *replayable*: the
audit record can carry the mutations rather than a database file, and anyone
can reconstruct D* and re-run both queries. The shipped file is opened
read-only and never written.

Generation is mutation-targeted rather than random, after the data-generation
line the draft cites (Chandra et al. 2015): the comparison literals in either
query name the boundary rows worth constructing, which is exactly what a
weakened predicate needs and what Spider's single shipped instance lacks.
"""
import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

from backend.query_executor import ExecutionResult, compare_results, is_safe_query
from backend.sql_blocks import BlockError, schema_of, split_blocks, unquote

OBSERVATION_ROW_CAP = 20000      # beyond this, a result is unknown, not compared
QUERY_STEP_BUDGET = 5_000_000    # SQLite VM steps per query
PROGRESS_INTERVAL = 1000         # VM steps between budget checks
GENERATION_BUDGET = 60           # candidate instances tried per request
ROWS_PER_TARGET = 4              # rows mutated per (table, column) target
EXCERPT_ROWS = 10                # rows kept in an observation for the audit trail

_LITERAL = r"(-?\d+(?:\.\d+)?|'(?:[^']|'')*')"
_COLUMN = r'((?:[A-Za-z_]\w*|"[^"]+")\s*\.\s*)?([A-Za-z_]\w*|"[^"]+")'
_OP = r"(>=|<=|<>|!=|=|>|<)"
_COL_OP_LIT = re.compile(r"%s\s*%s\s*%s" % (_COLUMN, _OP, _LITERAL))
_LIT_OP_COL = re.compile(r"%s\s*%s\s*%s" % (_LITERAL, _OP, _COLUMN))


@dataclass(frozen=True)
class Mutation:
    sql: str
    description: str


@dataclass(frozen=True)
class Instance:
    id: str
    base_path: str
    mutations: Tuple[Mutation, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {"id": self.id, "base": Path(self.base_path).name,
                "mutations": [{"sql": m.sql, "description": m.description}
                              for m in self.mutations]}


@dataclass(frozen=True)
class Observation:
    instance_id: str
    valid: bool                       # constraint-valid after the mutations
    diverges: Optional[bool]          # None: not observed either way
    comparison: Dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None


# ── the sandbox ──────────────────────────────────────────────────────────────

def _read_only(path: str) -> sqlite3.Connection:
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)


def _fk_violations(conn: sqlite3.Connection) -> Optional[set]:
    """Current foreign-key violations, or None when SQLite cannot check them
    (a key declared against a non-unique column makes the pragma fail)."""
    try:
        return set(conn.execute("PRAGMA foreign_key_check").fetchall())
    except sqlite3.Error:
        return None


def open_instance(instance: Instance) -> Tuple[sqlite3.Connection, Optional[str]]:
    """An in-memory copy with the mutations applied, and why it is invalid.

    Key, uniqueness and NOT NULL constraints reject a mutation as it runs.
    Foreign keys are checked afterwards against the shipped database's own
    violations, because some shipped databases already contain a few, and a
    mutation is only to blame for the ones it introduced.
    """
    source = _read_only(instance.base_path)
    memory = sqlite3.connect(":memory:")
    try:
        source.backup(memory)
    finally:
        source.close()
    if not instance.mutations:
        return memory, None           # the shipped database is what it is
    baseline = _fk_violations(memory)
    for mutation in instance.mutations:
        try:
            memory.execute(mutation.sql)
        except sqlite3.Error as exc:
            return memory, "mutation rejected (%s): %s" % (mutation.description, exc)
    after = _fk_violations(memory)
    if baseline is None or after is None:
        return memory, "foreign keys cannot be checked on this database"
    introduced = after - baseline
    if introduced:
        return memory, "mutation leaves %d dangling foreign key(s)" % len(introduced)
    return memory, None


def run(conn: sqlite3.Connection, sql: str) -> Tuple[Optional[ExecutionResult], Optional[str]]:
    """Execute under a step budget. (result, None) or (None, why unknown)."""
    safe, reason = is_safe_query(sql)
    if not safe:
        return None, reason
    steps = [0]

    def over_budget() -> int:
        steps[0] += PROGRESS_INTERVAL
        return 1 if steps[0] > QUERY_STEP_BUDGET else 0

    conn.set_progress_handler(over_budget, PROGRESS_INTERVAL)
    try:
        cursor = conn.execute(sql)
        raw = cursor.fetchmany(OBSERVATION_ROW_CAP + 1)
    except sqlite3.Error as exc:
        if steps[0] > QUERY_STEP_BUDGET:
            return None, "query exceeded its step budget"
        return None, "query failed: %s" % exc
    finally:
        conn.set_progress_handler(None, 0)
    if len(raw) > OBSERVATION_ROW_CAP:
        return None, "result exceeds the %d-row observation cap" % OBSERVATION_ROW_CAP
    # Columns are keyed by position as well as name: `SELECT a.name, b.name`
    # would otherwise collapse into one column and hide a difference.
    columns = ["%d:%s" % (i, d[0]) for i, d in enumerate(cursor.description or [])]
    rows = [dict(zip(columns, r)) for r in raw]
    return ExecutionResult(success=True, rows=rows, columns=columns,
                           row_count=len(rows)), None


def observe(instance: Instance, reference_sql: str, student_sql: str) -> Observation:
    """Run both queries on one instance and report what was actually seen."""
    conn, invalid = open_instance(instance)
    try:
        if invalid:
            return Observation(instance.id, False, None, error=invalid)
        reference, ref_error = run(conn, reference_sql)
        student, stu_error = run(conn, student_sql)
    finally:
        conn.close()
    errors = [side + ": " + err for side, err in
              (("reference", ref_error), ("student", stu_error)) if err]
    if errors:
        return Observation(instance.id, True, None, error="; ".join(errors))
    comparison = compare_results(reference, student)
    return Observation(instance.id, True, not comparison.are_equivalent,
                       comparison=_excerpt(comparison.to_dict()))


def _excerpt(comparison: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(comparison)
    for key in ("missing_rows", "extra_rows", "matching_rows"):
        out[key] = out.get(key, [])[:EXCERPT_ROWS]
    return out


# ── where to look: targets named by the queries ──────────────────────────────

def _literal_value(text: str) -> Any:
    if text.startswith("'"):
        return text[1:-1].replace("''", "'")
    return float(text) if "." in text else int(text)


def _comparisons(own_text: str) -> Iterator[Tuple[str, str, Any]]:
    """(qualifier, column, literal) for each column-vs-literal comparison."""
    for match in _COL_OP_LIT.finditer(own_text):
        qual, col, _op, lit = match.groups()
        yield (qual or "").rstrip(" .").strip(), col, _literal_value(lit)
    for match in _LIT_OP_COL.finditer(own_text):
        lit, _op, qual, col = match.groups()
        yield (qual or "").rstrip(" .").strip(), col, _literal_value(lit)


def _resolve_tables(block_tables, qualifier: str, column: str, schema) -> List[str]:
    column = unquote(column)
    if qualifier:
        return [t for a, t in block_tables
                if a == unquote(qualifier) and column in schema.get(t, ())]
    return [t for _a, t in block_tables if column in schema.get(t, ())]


def boundary_targets(reference_sql: str, student_sql: str,
                     db_path: str) -> List[Tuple[str, str, Any]]:
    """(table, column, literal) triples taken from either query's comparisons.

    Setting a row's column to the literal is the instance that tells `>=`
    from `>`. Both queries contribute, because the weakened side and the
    intended side may name the boundary differently. A comparison whose column
    no table in its block owns (a keyword, an alias) yields nothing.
    """
    conn = _read_only(db_path)
    try:
        schema = schema_of(conn)
    finally:
        conn.close()
    targets: List[Tuple[str, str, Any]] = []
    for sql, prefix in ((reference_sql, "R"), (student_sql, "S")):
        try:
            blocks = split_blocks(sql, prefix)
        except BlockError:
            continue
        for block in blocks:
            for qual, col, lit in _comparisons(block.own_text):
                for table in _resolve_tables(block.tables, qual, col, schema):
                    target = (table, unquote(col), lit)
                    if target not in targets:
                        targets.append(target)
    return targets


def _query_tables(reference_sql: str, student_sql: str) -> List[str]:
    tables: List[str] = []
    for sql, prefix in ((reference_sql, "R"), (student_sql, "S")):
        try:
            for block in split_blocks(sql, prefix):
                tables.extend(t for _a, t in block.tables if t not in tables)
        except BlockError:
            continue
    return tables


def _sample_rowids(db_path: str, table: str, n: int) -> List[int]:
    conn = _read_only(db_path)
    try:
        ids = [r[0] for r in conn.execute("SELECT rowid FROM [%s] ORDER BY rowid" % table)]
    except sqlite3.Error:
        return []                 # WITHOUT ROWID tables, or a derived-table id
    finally:
        conn.close()
    if len(ids) <= n:
        return ids
    step = len(ids) / float(n)
    return [ids[int(k * step)] for k in range(n)]


_NUMERIC_AFFINITY = ("INT", "REAL", "FLOA", "DOUB", "NUM", "DEC")


def _fresh_key(table: str, column: str, declared_type: str) -> str:
    if any(word in declared_type.upper() for word in _NUMERIC_AFFINITY):
        return "(SELECT MAX([%s]) + 1 FROM [%s])" % (column, table)
    return "src.[%s] || '#dup'" % column


def _table_columns(db_path: str, table: str) -> list:
    conn = _read_only(db_path)
    try:
        return conn.execute("PRAGMA table_info([%s])" % table).fetchall()
    except sqlite3.Error:
        return []
    finally:
        conn.close()


def _existing_key_value(table: str, column: str, others: List[str]) -> str:
    """A value `column` already holds that, beside the source row's other key
    columns, forms a key no row has -- so the copy joins an existing group
    and every foreign key it carries still resolves."""
    clash = " AND ".join(["w.[%s] = v.[%s]" % (column, column)]
                         + ["w.[%s] = src.[%s]" % (o, o) for o in others])
    return ("(SELECT v.[%s] FROM [%s] AS v WHERE NOT EXISTS "
            "(SELECT 1 FROM [%s] AS w WHERE %s) ORDER BY v.rowid LIMIT 1)"
            % (column, table, table, clash))


def _insert_copy(table: str, rowid: int, names: List[str], values: List[str],
                 guard: Optional[str] = None) -> str:
    where = "src.rowid = %d" % rowid + (" AND %s IS NOT NULL" % guard if guard else "")
    return "INSERT INTO [%s] (%s) SELECT %s FROM [%s] AS src WHERE %s" % (
        table, ", ".join(names), ", ".join(values), table, where)


def duplicate_row_inserts(db_path: str, table: str, rowid: int) -> List[str]:
    """INSERTs that copy one row so that a group can grow, or none.

    The only mutation that can grow a group: when every group holds one row,
    `HAVING COUNT(*) > 1` is empty on the instance and stays empty under any
    update, deletion or NULL. Non-key columns are copied, so foreign keys
    still resolve. A single-column key gets a fresh value. A composite key --
    a junction table, where group counts usually live -- gets one copy per key
    column: the others are kept and that one moves to a value the column
    already holds. A copy that breaks some other uniqueness rule is rejected
    when the instance is opened, like any invalid mutation.
    """
    columns = _table_columns(db_path, table)
    keys = [c[1] for c in sorted((c for c in columns if c[5] > 0), key=lambda c: c[5])]
    copied = ["src.[%s]" % c[1] for c in columns]
    names = ["[%s]" % c[1] for c in columns]
    if not columns:
        return []
    if not keys:
        return [_insert_copy(table, rowid, names, copied)]
    if len(keys) == 1:
        column = next(c for c in columns if c[1] == keys[0])
        if column[2].upper() == "INTEGER":       # rowid alias: SQLite assigns one
            keep = [k for k, c in enumerate(columns) if c[1] != keys[0]]
            return [_insert_copy(table, rowid, [names[k] for k in keep],
                                 [copied[k] for k in keep])]
        values = [_fresh_key(table, c[1], c[2]) if c[1] == keys[0] else v
                  for c, v in zip(columns, copied)]
        return [_insert_copy(table, rowid, names, values)]
    inserts = []
    for key in keys:
        moved = _existing_key_value(table, key, [k for k in keys if k != key])
        values = [moved if c[1] == key else v for c, v in zip(columns, copied)]
        inserts.append(_insert_copy(table, rowid, names, values, guard=moved))
    return inserts


def _sql_literal(value: Any) -> str:
    if isinstance(value, str):
        return "'%s'" % value.replace("'", "''")
    return repr(value)


# ── generation ───────────────────────────────────────────────────────────────

def _candidate_mutations(base: Instance, reference_sql: str,
                         student_sql: str) -> Iterator[Mutation]:
    """Boundary rows, their neighbours, deletions, duplicates, then NULLs.

    The exact literal separates `>=` from `>`; one step either side separates
    `=` or `<>` from an inequality, which is what refutes a repair that only
    agrees with the reference by accident. Deletions shrink groups and
    duplicates grow them, which is what a threshold on a count needs.
    """
    targets = boundary_targets(reference_sql, student_sql, base.base_path)
    neighbours = [(t, c, v + d) for t, c, v in targets
                  if isinstance(v, (int, float)) and not isinstance(v, bool) for d in (1, -1)]
    for table, column, value in targets + neighbours:
        for rowid in _sample_rowids(base.base_path, table, ROWS_PER_TARGET):
            yield Mutation(
                "UPDATE [%s] SET [%s] = %s WHERE rowid = %d"
                % (table, column, _sql_literal(value), rowid),
                "row %d of %s has %s = %r" % (rowid, table, column, value))
    tables = _query_tables(reference_sql, student_sql)
    for table in tables:
        for rowid in _sample_rowids(base.base_path, table, ROWS_PER_TARGET):
            yield Mutation("DELETE FROM [%s] WHERE rowid = %d" % (table, rowid),
                           "row %d of %s removed" % (rowid, table))
    for table in tables:
        for rowid in _sample_rowids(base.base_path, table, ROWS_PER_TARGET):
            for insert in duplicate_row_inserts(base.base_path, table, rowid):
                yield Mutation(insert, "row %d of %s duplicated" % (rowid, table))
    for table, column, _literal in targets:
        for rowid in _sample_rowids(base.base_path, table, ROWS_PER_TARGET):
            yield Mutation("UPDATE [%s] SET [%s] = NULL WHERE rowid = %d"
                           % (table, column, rowid),
                           "row %d of %s has NULL %s" % (rowid, table, column))


def _block_tables(sql: str, prefix: str) -> Optional[List[str]]:
    """Every table a query reads, lowercased, or None if it cannot be split."""
    try:
        return [t.lower() for block in split_blocks(sql, prefix) for _a, t in block.tables]
    except BlockError:
        return None


def _referrers(db_path: str) -> Dict[str, List[str]]:
    """For each table, the tables whose foreign keys point at it."""
    conn = _read_only(db_path)
    try:
        names = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")]
        referrers: Dict[str, List[str]] = {}
        for name in names:
            try:
                keys = conn.execute("PRAGMA foreign_key_list([%s])" % name).fetchall()
            except sqlite3.Error:
                continue
            for parent in {k[2].lower() for k in keys} - {name.lower()}:
                referrers.setdefault(parent, []).append(name)
        return referrers
    finally:
        conn.close()


def _emptying_order(table: str, referrers: Dict[str, List[str]]) -> List[str]:
    """`table` and every table that refers to it, referrers first, so that
    no foreign key is left dangling."""
    order: List[str] = []
    seen: set = set()

    def visit(name: str) -> None:
        if name.lower() in seen:
            return
        seen.add(name.lower())
        for child in referrers.get(name.lower(), []):
            visit(child)
        order.append(name)

    visit(table)
    return order


def emptied_table_instances(base: Instance, reference_sql: str,
                            other_sql: str) -> List[Instance]:
    """One instance per table `other_sql` reads and the reference does not,
    with that table empty.

    A query that keeps an unneeded table as a cross join repeats every row
    equally. DISTINCT, MIN, MAX, AVG and a top-1 by count all hide that, and
    deleting or copying single rows keeps it uniform, so only an empty table
    shows the difference. Tables that refer to it are emptied first.
    """
    reference, other = _block_tables(reference_sql, "R"), _block_tables(other_sql, "S")
    if reference is None or other is None:
        return []
    extra = [t for k, t in enumerate(other) if t not in reference and t not in other[:k]]
    if not extra:
        return []
    referrers = _referrers(base.base_path)
    return [Instance("cex.empty.%s" % table, base.base_path, base.mutations + tuple(
                Mutation("DELETE FROM [%s]" % name, "%s emptied" % name)
                for name in _emptying_order(table, referrers)))
            for table in extra]


def generate_counterexample(base: Instance, reference_sql: str, student_sql: str,
                            budget: int = GENERATION_BUDGET,
                            on_candidate: Optional[Callable[[Instance], None]] = None
                            ) -> Optional[Tuple[Instance, Observation]]:
    """A constraint-valid instance on which the two queries diverge, or None.

    None means none was found within the budget -- which, as the draft says
    of the bundle, does not imply equivalence.
    """
    return find_instance(base, reference_sql, student_sql,
                         lambda obs: bool(obs.diverges), budget, on_candidate)


def find_instance(base: Instance, reference_sql: str, student_sql: str,
                  wanted: Callable[[Observation], bool],
                  budget: int = GENERATION_BUDGET,
                  on_candidate: Optional[Callable[[Instance], None]] = None
                  ) -> Optional[Tuple[Instance, Observation]]:
    """The first constraint-valid candidate whose observation is `wanted`."""
    for k, mutation in enumerate(_candidate_mutations(base, reference_sql, student_sql)):
        if k >= budget:
            break
        instance = Instance("cex.gen.%d" % k, base.base_path,
                            base.mutations + (mutation,))
        if on_candidate:
            on_candidate(instance)
        obs = observe(instance, reference_sql, student_sql)
        if obs.valid and wanted(obs):
            return instance, obs
    return None
