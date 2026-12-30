"""Safety check for model-written SQL: one read query over mart_olist only."""

import json

import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.tokens import TokenType

SCHEMA = "mart_olist"


class UnsafeQuery(ValueError):
    pass


def check_query(sql: str) -> str:
    """Return the SQL without trailing ';' and comments, or raise UnsafeQuery."""
    try:
        return _check(sql)
    except UnsafeQuery:
        raise
    except Exception as error:  # if the check itself fails, refuse
        raise UnsafeQuery(f"Could not check the SQL, send a simpler query: {error}") from error


def _check(sql: str) -> str:
    sql, query = _one_select(sql, "duckdb")
    cte_names = {_fold(cte.alias) for cte in query.find_all(exp.CTE)}
    for table in query.find_all(exp.Table):
        allowed = isinstance(table.this, exp.Identifier) and not table.catalog and (
            _fold(table.db) == SCHEMA.encode() or (not table.db and _fold(table.name) in cte_names)
        )
        if not allowed:
            raise UnsafeQuery(
                f"Table not allowed: {table.sql(dialect='duckdb')}. "
                f"Read only from {SCHEMA}.<table>."
            )

    _check_as_duckdb(sql)
    return sql


def check_bigquery(sql: str, tables) -> str:
    """The same check for BigQuery, where `tables` are the mart names that may be read.

    Only what is known to be safe passes. BigQueryWarehouse checks again with a dry run.
    """
    try:
        return _check_bigquery(sql, set(tables))
    except UnsafeQuery:
        raise
    except Exception as error:  # if the check itself fails, refuse
        raise UnsafeQuery(f"Could not check the SQL, send a simpler query: {error}") from error


def _check_bigquery(sql: str, marts: set) -> str:
    sql, query = _one_select(sql, "bigquery")
    cte_names = {cte.alias.lower() for cte in query.find_all(exp.CTE)}
    for table in query.find_all(exp.Table):
        allowed = isinstance(table.this, exp.Identifier) and not table.catalog and (
            (table.db == SCHEMA and table.name in marts)
            or (not table.db and table.name.lower() in cte_names)
        )
        if not allowed:
            raise UnsafeQuery(
                f"Table not allowed: {table.sql(dialect='bigquery')}. "
                f"Read only from {SCHEMA}.<table>."
            )
    for node in query.walk():
        if _unsafe_call(node):
            raise UnsafeQuery(f"Function or variable not allowed: {node.sql(dialect='bigquery')}")
    return sql


def _unsafe_call(node: exp.Expression) -> bool:
    """Unknown, user-defined, remote, AI and ML functions, and functions that tell who runs."""
    if isinstance(node, (exp.Anonymous, exp.Parameter, exp.SessionParameter, exp.SessionUser, exp.CurrentUser)):
        return True
    if isinstance(node, exp.Dot):  # a function with a dataset or project before its name
        return isinstance(node.expression, exp.Func)
    return type(node).__name__.startswith(("AI", "ML", "Predict", "VectorSearch"))


def _one_select(sql: str, dialect: str) -> tuple[str, exp.Expression]:
    """Cut trailing ';' and comments, and accept exactly one SELECT."""
    # cut first, so the text that is checked is the text that is returned
    tokens = Dialect.get_or_raise(dialect).tokenize(sql)
    ends = [token.end for token in tokens if token.token_type != TokenType.SEMICOLON]
    if not ends:
        raise UnsafeQuery("Send exactly one SELECT query.")
    sql = sql[: ends[-1] + 1].strip()

    statements = sqlglot.parse(sql, read=dialect)
    if len(statements) != 1 or statements[0] is None:
        raise UnsafeQuery("Send exactly one SELECT query.")
    query = statements[0]
    if not isinstance(query, (exp.Select, exp.SetOperation)):
        raise UnsafeQuery("Only SELECT queries are allowed.")
    return sql, query


def _fold(name: str) -> bytes:
    """Lower-case ASCII only, as DuckDB does when it matches names."""
    return name.encode().lower()


def _check_as_duckdb(sql: str) -> None:
    """Check again on DuckDB's own parse tree, since DuckDB is what runs the query."""
    with duckdb.connect(config={"enable_external_access": False}) as con:
        # parses only, never runs the query
        text = con.execute("select json_serialize_sql(?::varchar)", [sql]).fetchone()[0]
    tree = json.loads(text)
    if tree["error"] or len(tree["statements"]) != 1:
        raise UnsafeQuery("Send exactly one SELECT query that DuckDB can parse.")
    _walk(tree["statements"][0], frozenset())


def _walk(node, ctes: frozenset) -> None:
    """Refuse any data source other than mart_olist tables and CTEs in scope."""
    if isinstance(node, list):
        for item in node:
            _walk(item, ctes)
        return
    if not isinstance(node, dict):
        return

    kind = node.get("type")
    if kind == "BASE_TABLE":
        # an unknown bare name would be read as a file or a system view
        in_scope = not node["schema_name"] and _fold(node["table_name"]) in ctes
        if node["catalog_name"] or not (_fold(node["schema_name"]) == SCHEMA.encode() or in_scope):
            raise UnsafeQuery(
                f"Table not allowed: {node['table_name']}. Read only from {SCHEMA}.<table>."
            )
    elif kind == "SHOW_REF":
        raise UnsafeQuery("DESCRIBE, SHOW and SUMMARIZE are not allowed.")
    elif kind == "TABLE_FUNCTION" and node["function"]["function_name"] != "unnest":
        raise UnsafeQuery(f"Table functions are not allowed. Read only from {SCHEMA}.<table>.")
    # a CTE sees only the ones defined before it
    for entry in node.get("cte_map", {}).get("map", []):
        _walk(entry["value"], ctes)
        ctes = ctes | {_fold(entry["key"])}
    for key, child in node.items():
        if key == "cte_map":
            continue
        # only the recursive part of a recursive CTE may refer to itself
        if key == "right" and kind == "RECURSIVE_CTE_NODE":
            _walk(child, ctes | {_fold(node["cte_name"])})
        else:
            _walk(child, ctes)
