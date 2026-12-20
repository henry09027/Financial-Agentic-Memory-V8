#!/usr/bin/env python3
"""FinPIT Tier 3 - Metadata-only: the LLM sees NO rows. It writes ONE SQLite query; the harness runs it and
the evidence_id values returned are the prediction.

    python finpit_tier3_metadata_only.py --input edgar.parquet --smoke-test
    python finpit_tier3_metadata_only.py --input broker.parquet --conditions 3.1_mcp_schema 3.2_mcp_semantic_yaml
    python finpit_tier3_metadata_only.py --input broker.parquet --resume
    python finpit_tier3_metadata_only.py --self-test --input edgar.parquet   # CPU: fake model + worked-example SQL

Conditions (paired on identical examples; user message = the full question):
  3.1_mcp_schema        Prompt 2 (text-to-SQL) with the flat evidence table DDL, column notes and data notes.
  3.2_mcp_semantic_yaml 3.1 plus the domain's YAML semantic model appended to the system prompt
                        (built-in copy of the worked-example YAML; --semantic-model-dir/<domain>.yaml overrides).
  3.3_kg_traditional    Prompt 3 (knowledge-graph query writer) + graph schema: Evidence and entity node tables
                        (EDGAR Company / Filing / History; broker Firm / Ticker / History) and Evidence -> entity
                        edge tables (src, dst). The graph is built from the example's records by fixed rules.
  3.4_kg_temporal       3.3 plus NEXT (each version -> the next distinct-date version of the same History) and
                        SAME_DATE (same History, same date; both directions) edge tables.
  3.5_kg_valid_time     3.3 plus Evidence.valid_from (its date) and Evidence.valid_to (the next distinct date in
                        the same History, NULL if none).
The query runs read-only on an in-memory SQLite database holding exactly that example's records (table
allow-list, statement time limit, row limit). The result needs exactly one column named evidence_id (other
columns are ignored); every row counts. Output that is not a SELECT/WITH statement -> sql_output_error; a
statement that fails (syntax, unknown column, policy, timeout) -> sql_execution_error; a result without a
usable evidence_id column -> sql_bad_result_shape; zero rows is a valid, empty prediction (counted in
sql_no_record_rate). Python never repairs a query.

Per item: time_seconds (LLM + graph build + SQL), tokens, FULL LLM input/output, the SQL text.
Summary adds SQL output-error, execution-error (compile / policy / timeout / runtime), bad-shape and
no-record rates. Shared harness: finpit_common.py. Exit codes: 0 complete, 1 error, 130 interrupted.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import time

from finpit_common import (DOMAINS, EXIT_OK, SUBSTITUTES, Domain, configure_domains, reset_domains, Method, OutputError, RunContext, call_failure, count_sql,
                           create_flat_table, domain_of, execute_sql, extract_sql, input_error_result, load_examples,
                           lock_database, main_for, make_result, new_sql_counters, quote_ident, require,
                           self_test_harness, validate_example)

CONDITIONS = ("3.1_mcp_schema", "3.2_mcp_semantic_yaml", "3.3_kg_traditional", "3.4_kg_temporal", "3.5_kg_valid_time")
MCP_CONDITIONS, KG_CONDITIONS = CONDITIONS[:2], CONDITIONS[2:]

# ---------------------------------------------------------------------------
# Prompts (worked examples 3.C)
# ---------------------------------------------------------------------------
MCP_PROMPT = """You translate evidence-retrieval questions into SQLite SQL.
Return exactly ONE read-only SQL query, with one result column named evidence_id.
The question may request a JSON list: ignore only that output-format request and
return SQL instead, with no explanation or markdown.
Use only the evidence table with this schema:
{ddl}
Columns:
{columns}
Data notes:
{notes}
Dates are ISO YYYY-MM-DD strings. Use SQLite syntax, not QUALIFY.
Return all and only the requested supporting rows, each evidence_id once. For
comparisons return the supporting rows specified by the question, not an
aggregate answer or only a winner.
Use the date bounds and selection rules stated in the question. The table
contains exactly that question's supplied evidence.
Do not invent evidence IDs. Do not change data, inspect system tables, attach
files, or load extensions."""
SEMANTIC_SUFFIX = "\n\nAdditional evidence semantic model (YAML):\n"
KG_PROMPT = """You are a query writer for a knowledge graph. You receive a question and the
schema of a property graph stored in SQLite, NOT the graph's data. Write ONE
read-only SQLite statement that, run against the graph, returns exactly the
evidence records the question requires. The result must have one column named
evidence_id holding Evidence.evidence_id values; other columns are ignored.
Encode every condition the question states (identifiers, periods, dates,
windows, thresholds, ordering, cutoff) in the query; do not guess data values
it does not state. Use only the tables and columns in the schema. Double-quote
identifiers that are SQL keywords, e.g. "end". Dates are ISO text (YYYY-MM-DD)
and compare correctly as strings. SELECT or WITH only (CTEs, recursive CTEs and
window functions are allowed); no other statement. Use SQLite syntax, not QUALIFY. Output ONLY the SQL
statement, without Markdown or commentary. The question's answer-format
instruction is met by your query's result: do not output a JSON list."""

SEMANTIC_MODELS = {
    "edgar": """semantic_model:
  table: evidence
  grain: one row = one value of one metric, for one company and one period,
         as reported in one filing
  identity:
    record: evidence_id
    company: cik            # also identified by ticker and entity_name
    figure: [cik, taxonomy, concept, unit, start, end]
                            # all versions of one figure share this key
  fields:
    item:   {type: text, meaning: benchmark metric name, match: exact string}
    concept: {type: text, meaning: XBRL concept name}
    start:  {type: date, format: YYYY-MM-DD}
    end:    {type: date, format: YYYY-MM-DD, note: SQL keyword, quote as "end"}
    form:   {type: text, values: [10-K, 10-K/A, 10-Q, 10-Q/A]}
    accn:   {type: text, meaning: accession number of the filing}
    filed:  {type: date, meaning: filing date}
    val:    {type: number, unit: see unit}
  period_rules:
    annual: "A period of 350 to 378 days: julianday(end) - julianday(start)."
    fiscal_year_ending_in_YYYY: "An annual period whose end date is in YYYY.
                                 Fiscal years need not match calendar years."
  temporal_rules:
    as_of: "Admissible records have filed <= as_of (inclusive)."
    latest_version: "For one figure key, the admissible record with the
                     maximum filed date."
    amendments: "10-K/A and 10-Q/A are ordinary versions; order only by filed."
  output:
    column: evidence_id
    rule: "Return all and only supporting rows, each once; never aggregates."
""",
    "broker": """semantic_model:
  table: evidence
  grain: one row = one analyst price-target report
  identity:
    report: evidence_id
    history: [firm, ticker]      # one firm's series of reports on one ticker
  fields:
    date:               {type: date, format: YYYY-MM-DD}
    firm:               {type: text, match: exact string as stored}
    ticker:             {type: text, match: exact string as stored}
    priorPriceTarget:   {type: number, unit: USD per share}
    currentPriceTarget: {type: number, unit: USD per share}
  derived:
    revision_pct: 100 * (currentPriceTarget - priorPriceTarget) / priorPriceTarget
  temporal_rules:
    as_of:  "Admissible reports have date <= as_of (inclusive)."
    latest: "Within one history, the latest report is the admissible report
             with the maximum date."
    window: "A window [start, end] contains reports with start <= date <= end."
    first_in_window: "Earliest-dated report of a history inside the window."
    last_in_window:  "Latest-dated report of a history inside the window."
    ties:   "Questions never depend on two reports of one history sharing a date."
  output:
    column: evidence_id
    rule: "Return all and only supporting rows, each once; never aggregates."
""",
}


def semantic_model(domain: Domain, semantic: dict[str, str]) -> str:
    """The domain's YAML with hidden fields removed (identity keys use their visible substitute)."""
    text = semantic[domain.name]
    for name in domain.hidden:
        text = "\n".join(line for line in text.splitlines() if not line.strip().startswith(f"{name}:")) + "\n"
        text = text.replace(f", {name},", f", {SUBSTITUTES.get(name, name)},")
    return text


def mcp_system(domain: Domain, condition: str, semantic: dict[str, str]) -> str:
    prompt = MCP_PROMPT.format(ddl=domain.ddl, columns=domain.columns_text, notes=domain.notes_text)
    return prompt + (SEMANTIC_SUFFIX + semantic_model(domain, semantic) if condition == MCP_CONDITIONS[1] else "")


# ---------------------------------------------------------------------------
# Knowledge graph (worked examples 3.B): rules only, no model
# ---------------------------------------------------------------------------
# label -> (columns shown and stored, source record fields in the same order); node key = all those fields
KG_ENTITIES = {
    "edgar": {"Company": (("cik", "ticker", "name"), ("cik", "ticker", "entity_name"), "REPORTED_BY"),
              "Filing": (("accn", "form", "filed"), ("accn", "form", "filed"), "IN_FILING"),
              "History": (("cik", "taxonomy", "concept", "item", "unit", "start", "end"),
                          ("cik", "taxonomy", "concept", "item", "unit", "start", "end"), "IN_HISTORY")},
    "broker": {"Firm": (("name",), ("firm",), "ISSUED_BY"),
               "Ticker": (("symbol",), ("ticker",), "ABOUT"),
               "History": (("firm", "ticker"), ("firm", "ticker"), "IN_HISTORY")},
}
def kg_entities(domain: Domain) -> dict[str, tuple[tuple[str, ...], tuple[str, ...], str]]:
    """KG_ENTITIES without the domain's hidden fields (EDGAR v7: History drops concept; item identifies the figure)."""
    out = {}
    for label, (columns, fields, edge) in KG_ENTITIES[domain.name].items():
        pairs = [(column, source) for column, source in zip(columns, fields) if source not in domain.hidden]
        out[label] = (tuple(c for c, _ in pairs), tuple(f for _, f in pairs), edge)
    return out


KG_EVIDENCE_COLUMNS = {"edgar": ("evidence_id", "val", "filed"),
                       "broker": ("evidence_id", "date", "priorPriceTarget", "currentPriceTarget")}
KG_SCHEMA_TEXT = {
    "edgar": {
        "nodes": """Node tables
  Evidence(node_id, evidence_id, val, filed{valid})
  Company(node_id, cik, ticker, name)
  Filing(node_id, accn, form, filed)
  History(node_id, cik, taxonomy, concept, item, unit, start, "end")
          -- one node per figure (company, metric, unit, period);
          -- its Evidence nodes are the versions of that figure""",
        "edges": """Edge tables (src -> dst are node_ids)
  REPORTED_BY(src, dst)  Evidence -> Company
  IN_FILING(src, dst)    Evidence -> Filing
  IN_HISTORY(src, dst)   Evidence -> History""",
        "temporal": """  NEXT(src, dst)         Evidence -> the next distinct-filed-date version in the same History
  SAME_DATE(src, dst)    Evidence <-> Evidence in the same History with the same filed date""",
        "valid": """Evidence.valid_from   the filed date of this version
Evidence.valid_to     the filed date of the next version of the same figure
                      (NULL if none); the version is current from valid_from
                      until valid_to""",
        "keys": """Keys: Evidence.node_id equals evidence_id. Company, Filing and History node_ids
are label-prefixed hashes (e.g. 'Company:' followed by a 10-character hash).""",
    },
    "broker": {
        "nodes": """Node tables
  Evidence(node_id, evidence_id, date, priorPriceTarget, currentPriceTarget{valid})
  Firm(node_id, name)
  Ticker(node_id, symbol)
  History(node_id, firm, ticker)       -- one node per (firm, ticker) series""",
        "edges": """Edge tables (src -> dst are node_ids)
  ISSUED_BY(src, dst)    Evidence -> Firm
  ABOUT(src, dst)        Evidence -> Ticker
  IN_HISTORY(src, dst)   Evidence -> History""",
        "temporal": """  NEXT(src, dst)         Evidence -> the next distinct-date Evidence in the same History
  SAME_DATE(src, dst)    Evidence <-> Evidence in the same History with the same date""",
        "valid": """Evidence.valid_from   the report date
Evidence.valid_to     the date of the next report in the same History
                      (NULL if none); the report is current from valid_from
                      until valid_to""",
        "keys": """Keys: Evidence.node_id equals evidence_id. Firm, Ticker and History node_ids
are label-prefixed hashes (e.g. 'Firm:cf2916f647').""",
    },
}


# Column types and comments of every graph table (the DDL shown to the model AND executed to build the database).
KG_COLUMN_DOCS = {
    "broker": {
        "Evidence": {"node_id": ("TEXT", "node key; equals evidence_id"), "evidence_id": ("TEXT", "unique ID of the report"),
                     "date": ("TEXT", "report date, ISO YYYY-MM-DD"),
                     "priorPriceTarget": ("REAL", "price target before this report"),
                     "currentPriceTarget": ("REAL", "price target set by this report")},
        "Firm": {"node_id": ("TEXT", "node key ('Firm:' + hash)"), "name": ("TEXT", "brokerage firm that issued the report")},
        "Ticker": {"node_id": ("TEXT", "node key ('Ticker:' + hash)"), "symbol": ("TEXT", "stock ticker the report is about")},
        "History": {"node_id": ("TEXT", "node key ('History:' + hash); one row per (firm, ticker) series of reports"),
                    "firm": ("TEXT", "brokerage firm"), "ticker": ("TEXT", "stock ticker")},
    },
    "edgar": {
        "Evidence": {"node_id": ("TEXT", "node key; equals evidence_id"), "evidence_id": ("TEXT", "unique ID of the record"),
                     "val": ("REAL", "reported value, in History.unit"), "filed": ("TEXT", "filing date, ISO YYYY-MM-DD")},
        "Company": {"node_id": ("TEXT", "node key ('Company:' + hash)"), "cik": ("TEXT", "SEC Central Index Key"),
                    "ticker": ("TEXT", "stock ticker"), "name": ("TEXT", "company name")},
        "Filing": {"node_id": ("TEXT", "node key ('Filing:' + hash)"), "accn": ("TEXT", "accession number of the filing"),
                   "form": ("TEXT", "10-K, 10-K/A, 10-Q or 10-Q/A"), "filed": ("TEXT", "filing date, ISO YYYY-MM-DD")},
        "History": {"node_id": ("TEXT", "node key ('History:' + hash); one row per figure (company, metric, unit, "
                                        "period); its Evidence rows are the versions of that figure"),
                    "cik": ("TEXT", "SEC Central Index Key"), "taxonomy": ("TEXT", "XBRL taxonomy, e.g. us-gaap"),
                    "concept": ("TEXT", "XBRL concept name"), "item": ("TEXT", "benchmark metric name"),
                    "unit": ("TEXT", "unit of val, e.g. USD"), "start": ("TEXT", "period start, ISO YYYY-MM-DD"),
                    "end": ("TEXT", "period end, ISO YYYY-MM-DD")},
    },
}
KG_VALID_DOCS = {"broker": {"valid_from": ("TEXT", "the report date"),
                            "valid_to": ("TEXT", "date of the next report in the same History; NULL if none")},
                 "edgar": {"valid_from": ("TEXT", "the filed date of this version"),
                           "valid_to": ("TEXT", "filed date of the next version of the same figure; NULL if none")}}
KG_EDGE_DOCS = {"NEXT": "Evidence -> the next distinct-date Evidence in the same History (consecutive versions)",
                "SAME_DATE": "Evidence <-> Evidence in the same History with the same date (both directions)"}
KG_GUIDE = """How to read this graph: nodes AND edges are ordinary SQLite tables. A node table has one row per
node, keyed by node_id. An edge table has one row per edge: src is the node_id of the Evidence row and dst
the node_id of the node it points to. Follow an edge by JOINing its table (it is not a column or a
function), e.g. the {target} of each evidence record:
  FROM Evidence e JOIN {edge} x ON x.src = e.node_id JOIN {target} t ON t.node_id = x.dst
Every Evidence row has exactly one edge in each of {edges}."""
KG_VALID_NOTE = ("A version is current from valid_from (inclusive) until valid_to (exclusive); valid_to IS NULL means it "
                 "is still current.")


def kg_tables(domain: Domain, condition: str) -> dict[str, dict[str, tuple[str, str]]]:
    """{table: {column: (SQL type, comment)}} for one domain and KG condition, in schema order."""
    vocabulary = dict(domain.vocabulary)
    docs = {label: {column: (kind, comment + (f"; exactly one of: {', '.join(vocabulary[column])}"
                                               if label == "History" and column in vocabulary else ""))
                    for column, (kind, comment) in columns.items() if column not in domain.hidden}
            for label, columns in KG_COLUMN_DOCS[domain.name].items()}
    evidence = dict(docs["Evidence"])
    if condition == KG_CONDITIONS[2]:
        evidence.update(KG_VALID_DOCS[domain.name])
    tables = {"Evidence": evidence}
    for label, (columns, _, _) in kg_entities(domain).items():
        require(list(docs[label]) == ["node_id", *columns], f"KG_COLUMN_DOCS[{domain.name}][{label}] out of date")
        tables[label] = docs[label]
    edges = [(edge, label) for label, (_, _, edge) in kg_entities(domain).items()]
    if condition == KG_CONDITIONS[1]:
        edges += [("NEXT", "Evidence"), ("SAME_DATE", "Evidence")]
    for edge, target in edges:
        comment = KG_EDGE_DOCS.get(edge, f"Evidence -> {target}")
        tables[edge] = {"src": ("TEXT", "Evidence.node_id"), "dst": ("TEXT", f"{target}.node_id  -- {comment}")}
    return tables


def kg_ddl(domain: Domain, condition: str) -> str:
    statements = []
    for table, columns in kg_tables(domain, condition).items():
        lines = [f"  {quote_ident(name) if name == 'end' else name} {kind}{' PRIMARY KEY' if name == 'node_id' else ''}"
                 f"{',' if position < len(columns) - 1 else ' '}  -- {comment}"
                 for position, (name, (kind, comment)) in enumerate(columns.items())]
        statements.append(f"CREATE TABLE {table} (\n" + "\n".join(lines) + "\n);")
    return "\n".join(statements)


def kg_ddl_schema_text(domain: Domain, condition: str) -> str:
    entities = kg_entities(domain)
    first_label = next(iter(entities))
    guide = KG_GUIDE.format(target=first_label, edge=entities[first_label][2],
                            edges=", ".join(edge for _, _, edge in entities.values()))
    parts = [guide, "Schema:", kg_ddl(domain, condition)]
    if condition == KG_CONDITIONS[2]:
        parts.append(KG_VALID_NOTE)
    return "\n".join(parts)


def kg_schema_text(domain: Domain, condition: str, style: str = "ddl") -> str:
    """'ddl' (default): CREATE TABLE statements + edge-traversal note; 'md': the worked examples' abridged 3.B text."""
    if style == "ddl":
        return kg_ddl_schema_text(domain, condition)
    text = {key: value for key, value in KG_SCHEMA_TEXT[domain.name].items()}
    for name in domain.hidden:
        text = {key: value.replace(f", {name},", ",") for key, value in text.items()}
    valid = condition == KG_CONDITIONS[2]
    parts = [text["nodes"].format(valid=", valid_from, valid_to" if valid else ""), text["edges"]]
    if condition == KG_CONDITIONS[1]:
        parts[-1] += "\n" + text["temporal"]
    parts.append(text["keys"])
    if valid:
        parts.append("Column notes\n" + text["valid"])
    return "\n".join(parts)


def kg_system(domain: Domain, condition: str, style: str = "ddl") -> str:
    return f"{KG_PROMPT}\n\n{kg_schema_text(domain, condition, style)}"


def node_id(label: str, values: list) -> str:
    """'<Label>:' + first 10 hex characters of SHA-1 of the key values joined by '|' (Firm:cf2916f647 = Barclays)."""
    return f"{label}:" + hashlib.sha1("|".join("" if value is None else str(value) for value in values).encode()).hexdigest()[:10]


def build_graph(evidence: list[dict], domain: Domain, condition: str) -> dict[str, tuple[tuple[str, ...], list[tuple]]]:
    """{table: (columns, rows)} - a deterministic property graph of exactly these records."""
    require(condition in KG_CONDITIONS, f"Unknown KG condition {condition!r}")
    date = domain.date_field
    rows = sorted(evidence, key=lambda row: row["evidence_id"])
    tables: dict[str, tuple[tuple[str, ...], list[tuple]]] = {}
    histories: dict[str, dict[str, list[str]]] = {}
    for label, (columns, fields, edge) in kg_entities(domain).items():
        nodes: dict[str, tuple] = {}
        links = []
        for row in rows:
            values = [row.get(name) for name in fields]
            identifier = node_id(label, values)
            nodes.setdefault(identifier, (identifier, *values))
            links.append((row["evidence_id"], identifier))
            if label == "History":
                histories.setdefault(identifier, {}).setdefault(str(row.get(date)), []).append(row["evidence_id"])
        tables[label] = (("node_id", *columns), sorted(nodes.values()))
        tables[edge] = (("src", "dst"), links)
    valid_to: dict[str, str | None] = {}
    following, same = [], []
    for by_date in histories.values():
        dates = sorted(by_date)
        for position, day in enumerate(dates):
            later = dates[position + 1] if position + 1 < len(dates) else None
            for identifier in by_date[day]:
                valid_to[identifier] = later
                if later is not None:
                    following += [(identifier, successor) for successor in by_date[later]]
                same += [(identifier, other) for other in by_date[day] if other != identifier]
    evidence_columns = KG_EVIDENCE_COLUMNS[domain.name]
    if condition == KG_CONDITIONS[2]:
        tables["Evidence"] = (("node_id", *evidence_columns, "valid_from", "valid_to"),
                              [(row["evidence_id"], *(row.get(name) for name in evidence_columns), row.get(date),
                                valid_to[row["evidence_id"]]) for row in rows])
    else:
        tables["Evidence"] = (("node_id", *evidence_columns),
                              [(row["evidence_id"], *(row.get(name) for name in evidence_columns)) for row in rows])
    if condition == KG_CONDITIONS[1]:
        tables["NEXT"] = (("src", "dst"), sorted(following))
        tables["SAME_DATE"] = (("src", "dst"), sorted(same))
    return tables


def graph_database(tables: dict, domain: Domain, condition: str) -> sqlite3.Connection:
    """Executes exactly the DDL the model is shown, then loads the graph rows."""
    connection = sqlite3.connect(":memory:")
    connection.executescript(kg_ddl(domain, condition))
    layout = kg_tables(domain, condition)
    require(set(layout) == set(tables), f"Graph tables {sorted(tables)} != schema tables {sorted(layout)}")
    for name, (columns, rows) in tables.items():
        require(list(columns) == list(layout[name]), f"Graph columns of {name} differ from the schema")
        connection.executemany(f"INSERT INTO {quote_ident(name)} VALUES ({', '.join('?' for _ in columns)})", rows)
    lock_database(connection)
    return connection


def flat_database(evidence: list[dict], domain: Domain) -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    create_flat_table(connection, evidence, domain)
    lock_database(connection)
    return connection


def database_for(example: dict, condition: str) -> tuple[sqlite3.Connection, set[str], dict]:
    """(connection, readable tables, graph summary) for one (example, condition)."""
    domain = domain_of(example)
    if condition in MCP_CONDITIONS:
        return flat_database(example["evidence_list"], domain), {"evidence"}, {}
    tables = build_graph(example["evidence_list"], domain, condition)
    return graph_database(tables, domain, condition), set(tables), {name: len(rows) for name, (_, rows) in tables.items()}


# ---------------------------------------------------------------------------
# Method
# ---------------------------------------------------------------------------
def system_prompt(ctx: RunContext, domain: Domain, condition: str) -> str:
    cache = ctx.state.setdefault("prompts", {})
    if (domain.name, condition) not in cache:
        cache[(domain.name, condition)] = (mcp_system(domain, condition, ctx.state["semantic"]) if condition in MCP_CONDITIONS
                                           else kg_system(domain, condition, ctx.args.kg_schema))
    return cache[(domain.name, condition)]


def load_semantic_models(args: argparse.Namespace) -> dict[str, str]:
    models = dict(SEMANTIC_MODELS)
    if args.semantic_model_dir:
        for name in models:
            path = Path(args.semantic_model_dir) / f"{name}.yaml"
            if path.is_file():
                models[name] = path.read_text(encoding="utf-8")
    return models


def process(ctx: RunContext, batch: list[tuple[dict, str]]) -> list[dict]:
    ctx.state.setdefault("semantic", load_semantic_models(ctx.args))
    results, prepared = {}, []
    for example, condition in batch:
        key = f"{example['example_id']}::{condition}"
        try:
            validate_example(example)
            prepared.append((key, example, condition, [
                {"role": "system", "content": system_prompt(ctx, domain_of(example), condition)},
                {"role": "user", "content": example["question"]}]))
        except Exception as error:  # noqa: BLE001 - recorded as input_error
            results[key] = input_error_result(ctx, example, condition, error)
    calls = ctx.generate([messages for *_, messages in prepared])
    for (key, example, condition, _), call in zip(prepared, calls):
        started = time.perf_counter()
        predicted, status, error, sql = [], "ok", None, new_sql_counters()
        artifacts: dict = {"sql_statements": [], "fenced_output": None}
        if call["status"] != "ok":
            status, error = call_failure(call, "query_writer")
        else:
            try:
                query, artifacts["fenced_output"] = extract_sql(call["output_text"], ctx.args.thinking)
            except OutputError as failure:
                sql["output_errors"] += 1
                status, error = failure.kind, {"stage": "query_writer", "type": failure.kind, "message": str(failure)[:500]}
            else:
                artifacts["sql_statements"] = [query]
                connection, readable, artifacts["graph"] = database_for(example, condition)
                try:
                    outcome = execute_sql(connection, query, allowed_tables=readable, timeout=ctx.args.sql_timeout,
                                          max_rows=ctx.args.max_result_rows, need_evidence_id=True)
                finally:
                    connection.close()
                count_sql(sql, outcome)
                artifacts.update(sql_outcome=outcome.outcome, sql_error_kind=outcome.error_kind,
                                 sql_rows=len(outcome.ids), sql_duplicate_rows=len(outcome.ids) - len(set(outcome.ids)),
                                 sql_seconds=outcome.seconds)
                if outcome.outcome in ("ok", "no_rows"):
                    predicted = outcome.ids
                else:
                    status = "sql_execution_error" if outcome.outcome == "execution_error" else "sql_bad_result_shape"
                    error = {"stage": "sql_execution", "type": outcome.error_kind or outcome.outcome,
                             "message": outcome.error}
        results[key] = make_result(ctx, example, condition, status=status, error=error, predicted=predicted,
                                   calls=[call], tool_seconds=time.perf_counter() - started, artifacts=artifacts, sql=sql)
    return [results[f"{example['example_id']}::{condition}"] for example, condition in batch]


def fake_responder(messages: list[dict], call: int) -> str:
    """CPU stand-in exercising every SQL outcome."""
    graph = "Node tables" in messages[0]["content"]
    call += len(messages[-1]["content"])  # decorrelate from the condition order (5 conditions per example)
    if call % 5 == 0:
        return "SELECT nope FROM Evidence" if graph else "SELECT nope FROM evidence"            # compile error
    if call % 7 == 0:
        return "SELECT name AS evidence_id FROM sqlite_master"                                  # policy rejected
    if call % 11 == 0:
        return "I would query the evidence table."                                              # not SQL
    if call % 3 == 0:
        return "SELECT evidence_id FROM evidence WHERE 0" if not graph else "SELECT evidence_id FROM Evidence WHERE 0"
    sql = ("SELECT evidence_id FROM Evidence ORDER BY evidence_id LIMIT 2" if graph
           else "SELECT evidence_id FROM evidence ORDER BY evidence_id LIMIT 2")
    return "```sql\n" + sql + "\n```" if call % 2 == 0 else sql


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--kg-schema", choices=["ddl", "md"], default="ddl",
                        help="3.3-3.5 schema text: ddl (default) = CREATE TABLE statements + how to JOIN edge tables; "
                             "md = the worked examples' abridged 3.B notation (reproduces the md prompt exactly)")
    parser.add_argument("--semantic-model-dir", type=Path,
                        help="3.2: folder with <domain>.yaml overriding the built-in worked-example YAML")
    parser.add_argument("--sql-timeout", type=float, default=10.0, help="Seconds a generated query may run")
    parser.add_argument("--max-result-rows", type=int, default=10000)


METHOD = Method(tier="tier3_metadata_only", name="tier3_metadata_only", conditions=CONDITIONS,
                prompts={"mcp_prompt": MCP_PROMPT, "semantic_suffix": SEMANTIC_SUFFIX, "semantic_models": SEMANTIC_MODELS,
                         "kg_prompt": KG_PROMPT, "kg_schema_text": KG_SCHEMA_TEXT, "kg_column_docs": KG_COLUMN_DOCS,
                         "kg_valid_docs": KG_VALID_DOCS, "kg_edge_docs": KG_EDGE_DOCS, "kg_guide": KG_GUIDE,
                         "kg_valid_note": KG_VALID_NOTE,
                         "kg_rules": {"entities": {domain: {label: list(spec[:2]) + [spec[2]] for label, spec in specs.items()}
                                                   for domain, specs in KG_ENTITIES.items()},
                                      "evidence_columns": KG_EVIDENCE_COLUMNS, "node_id": "Label:sha1('|'.join)[:10]"}},
                process=process, responder=fake_responder, script=Path(__file__), add_arguments=add_arguments)

# ---------------------------------------------------------------------------
# Worked-example queries from FinPIT_worked_examples_*.md with the IDs the md reports ("Executed ->")
# ---------------------------------------------------------------------------
_EDGAR_L2, _EDGAR_L3 = "b_18b9d2c3aed0ca11e79e445c_10", "b_73b41031898bf1928c9176b6_10"
_BROKER_L2, _BROKER_L3 = "b_5a98993654596fb046e52576_10", "b_e974c579b50274672f6256dc_10"
WORKED_QUERIES = [
    ("b_cf51e43b79bf2d2fdd776ae2_10", "3.1_mcp_schema",
     """SELECT evidence_id FROM evidence WHERE accn = '0001374310-15-000031' AND item = 'share_based_compensation'
        AND start = '2015-07-01' AND "end" = '2015-09-30'""", ["e_37395464d2bc"]),
    ("b_cf51e43b79bf2d2fdd776ae2_10", "3.1_mcp_schema",  # md failure: CIK without zero padding
     """SELECT evidence_id FROM evidence WHERE cik = '1374310' AND item = 'share_based_compensation'""", []),
    (_EDGAR_L2, "3.1_mcp_schema",  # md failure: forgets the cutoff
     """SELECT evidence_id FROM (SELECT evidence_id, ROW_NUMBER() OVER (PARTITION BY cik, start, "end" ORDER BY filed DESC)
        AS rn FROM evidence WHERE ticker IN ('PNR', 'SPGI') AND item = 'selling_general_and_administrative_expense'
        AND julianday("end") - julianday(start) BETWEEN 350 AND 378 AND strftime('%Y', "end") = '2012') WHERE rn = 1""",
     ["e_440ce2b769c8", "e_6b5865e2bfa0"]),
    (_EDGAR_L3, "3.1_mcp_schema",  # md failure: fiscal year by START year
     """SELECT evidence_id FROM (SELECT evidence_id, ROW_NUMBER() OVER (PARTITION BY item, start, "end" ORDER BY filed DESC)
        AS rn FROM evidence WHERE ticker = 'SWK' AND item IN ('gross_profit', 'selling_general_and_administrative_expense')
        AND julianday("end") - julianday(start) BETWEEN 350 AND 378 AND strftime('%Y', start) IN ('2018', '2019')
        AND filed <= '2022-02-17') WHERE rn = 1""", ["e_ebd1a94582c1", "e_3fe420a19e85"]),
    (_EDGAR_L2, "3.3_kg_traditional",
     """SELECT evidence_id FROM (SELECT e.evidence_id, ROW_NUMBER() OVER (PARTITION BY h.node_id ORDER BY e.filed DESC) AS rn
        FROM Evidence e JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst
        JOIN REPORTED_BY rb ON rb.src = e.node_id JOIN Company c ON c.node_id = rb.dst
        WHERE c.ticker IN ('PNR', 'SPGI') AND h.item = 'selling_general_and_administrative_expense' AND h.unit = 'USD'
        AND julianday(h."end") - julianday(h.start) BETWEEN 350 AND 378 AND strftime('%Y', h."end") = '2012'
        AND e.filed <= '2015-01-07') WHERE rn = 1""", ["e_89d48f4e9f68", "e_6b5865e2bfa0"]),
    (_EDGAR_L2, "3.3_kg_traditional",  # md failure: joins node tables directly on node_id
     """SELECT e.evidence_id FROM Evidence e JOIN Company c ON e.node_id = c.node_id JOIN History h ON e.node_id = h.node_id
        WHERE c.ticker IN ('PNR', 'SPGI')""", []),
    (_EDGAR_L3, "3.4_kg_temporal",
     """SELECT e.evidence_id FROM Evidence e JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst
        JOIN REPORTED_BY rb ON rb.src = e.node_id JOIN Company c ON c.node_id = rb.dst
        WHERE c.ticker = 'SWK' AND h.item IN ('gross_profit', 'selling_general_and_administrative_expense')
        AND h.unit = 'USD' AND julianday(h."end") - julianday(h.start) BETWEEN 350 AND 378
        AND strftime('%Y', h."end") IN ('2018', '2019') AND e.filed <= '2022-02-17'
        AND NOT EXISTS (SELECT 1 FROM NEXT n JOIN Evidence nx ON nx.node_id = n.dst
                        WHERE n.src = e.node_id AND nx.filed <= '2022-02-17')""",
     ["e_c011317f0fc2", "e_ebd1a94582c1", "e_3fe420a19e85", "e_a3757c7319d4"]),
    (_EDGAR_L2, "3.5_kg_valid_time",
     """SELECT e.evidence_id FROM Evidence e JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst
        JOIN REPORTED_BY rb ON rb.src = e.node_id JOIN Company c ON c.node_id = rb.dst
        WHERE c.ticker IN ('PNR', 'SPGI') AND h.item = 'selling_general_and_administrative_expense' AND h.unit = 'USD'
        AND julianday(h."end") - julianday(h.start) BETWEEN 350 AND 378 AND strftime('%Y', h."end") = '2012'
        AND e.valid_from <= '2015-01-07' AND (e.valid_to IS NULL OR e.valid_to > '2015-01-07')""",
     ["e_89d48f4e9f68", "e_6b5865e2bfa0"]),
    ("b_581a464e96ad5ea2b143c7c5_10", "3.3_kg_traditional",
     """SELECT e.evidence_id FROM Evidence e JOIN ISSUED_BY ib ON ib.src = e.node_id JOIN Firm f ON f.node_id = ib.dst
        JOIN ABOUT ab ON ab.src = e.node_id JOIN Ticker t ON t.node_id = ab.dst
        WHERE f.name = 'Barclays' AND t.symbol = 'LII' AND e.date = '2015-03-17'""", ["e_82feeaeb3a3a"]),
    (_BROKER_L2, "3.1_mcp_schema",  # md failure: unaliased correlated subquery
     """SELECT evidence_id FROM evidence WHERE firm = 'Mizuho' AND ticker IN ('HCA', 'AMD')
        AND date = (SELECT MAX(date) FROM evidence WHERE ticker = evidence.ticker AND firm = 'Mizuho' AND date <= '2015-08-01')""",
     ["e_20cfc319dcdc"]),
    (_BROKER_L2, "3.1_mcp_schema",  # md failure: ORDER BY ... LIMIT inside a UNION branch
     """SELECT evidence_id FROM evidence WHERE firm = 'Mizuho' AND ticker = 'HCA' AND date <= '2015-08-01'
        ORDER BY date DESC LIMIT 1 UNION SELECT evidence_id FROM evidence WHERE firm = 'Mizuho' AND ticker = 'AMD'""", None),
    (_BROKER_L3, "3.4_kg_temporal",
     """SELECT e.evidence_id FROM Evidence e JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst
        WHERE h.ticker = 'DAL' AND h.firm IN ('Raymond James', 'Jefferies') AND e.date BETWEEN '2023-04-23' AND '2023-10-20'
        AND (NOT EXISTS (SELECT 1 FROM NEXT n JOIN Evidence p ON p.node_id = n.src
                         WHERE n.dst = e.node_id AND p.date >= '2023-04-23')
             OR NOT EXISTS (SELECT 1 FROM NEXT n JOIN Evidence s ON s.node_id = n.dst
                            WHERE n.src = e.node_id AND s.date <= '2023-10-20'))""",
     ["e_318698923985", "e_13294da6611d", "e_fefadae18c59", "e_a6c03fe10e72"]),
    (_BROKER_L3, "3.5_kg_valid_time",
     """SELECT e.evidence_id FROM Evidence e JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst
        WHERE h.ticker = 'DAL' AND h.firm IN ('Raymond James', 'Jefferies') AND e.valid_from BETWEEN '2023-04-23' AND '2023-10-20'
        AND (NOT EXISTS (SELECT 1 FROM Evidence p JOIN IN_HISTORY ip ON ip.src = p.node_id
                         WHERE ip.dst = h.node_id AND p.valid_to = e.valid_from AND p.valid_from >= '2023-04-23')
             OR e.valid_to IS NULL OR e.valid_to > '2023-10-20')""",
     ["e_318698923985", "e_13294da6611d", "e_fefadae18c59", "e_a6c03fe10e72"]),
]


# ---------------------------------------------------------------------------
# Oracle check: a reference query per template, built from each example's stored parameters, must return
# exactly the gold IDs on the flat table and on every KG variant. Validates the databases, not a model.
# ---------------------------------------------------------------------------
def _q(value):
    return "'" + str(value).replace("'", "''") + "'"

def _inlist(values):
    return "(" + ", ".join(_q(v) for v in values) + ")"

# Each builder returns SQL over a relation R(evidence_id, hist, <flat fields>) exposed as CTE "r".
_ORACLE_FLAT = {"broker": 'SELECT evidence_id, firm || \'|\' || ticker AS hist, firm, ticker, date AS d FROM evidence',
          "edgar": 'SELECT evidence_id, cik || \'|\' || taxonomy || \'|\' || item || \'|\' || unit || \'|\' || start || \'|\' || "end" AS hist, '
                   'cik, item, unit, start, "end", accn, filed AS d FROM evidence'}
_ORACLE_KG = {"broker": 'SELECT e.evidence_id, h.node_id AS hist, f.name AS firm, t.symbol AS ticker, e.date AS d FROM Evidence e '
                  'JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst '
                  'JOIN ISSUED_BY ib ON ib.src = e.node_id JOIN Firm f ON f.node_id = ib.dst '
                  'JOIN ABOUT ab ON ab.src = e.node_id JOIN Ticker t ON t.node_id = ab.dst',
        "edgar": 'SELECT e.evidence_id, h.node_id AS hist, c.cik, h.item, h.unit, h.start, h."end", fl.accn, e.filed AS d FROM Evidence e '
                 'JOIN IN_HISTORY ih ON ih.src = e.node_id JOIN History h ON h.node_id = ih.dst '
                 'JOIN REPORTED_BY rb ON rb.src = e.node_id JOIN Company c ON c.node_id = rb.dst '
                 'JOIN IN_FILING inf ON inf.src = e.node_id JOIN Filing fl ON fl.node_id = inf.dst'}

def oracle_sql(example: dict, graph: bool) -> str:
    """Reference query of the example's template, from its parameters (never shown to a model)."""
    p = json.loads(example["parameters"]) if isinstance(example["parameters"], str) else example["parameters"]
    domain, t = example["domain"], example["template_id"]
    r = (_ORACLE_KG if graph else _ORACLE_FLAT)[domain]
    latest = "SELECT evidence_id FROM (SELECT evidence_id, ROW_NUMBER() OVER (PARTITION BY hist ORDER BY d DESC) AS rn FROM s) WHERE rn = 1"
    annual = 'julianday("end") - julianday(start) BETWEEN 350 AND 378'
    if t == "L1_report_lookup":
        return f"WITH r AS ({r}) SELECT evidence_id FROM r WHERE firm = {_q(p['firm'])} AND ticker = {_q(p['ticker'])} AND d = {_q(p['report_date'])}"
    if t == "L2_latest_two_tickers":
        return (f"WITH r AS ({r}), s AS (SELECT * FROM r WHERE firm = {_q(p['firm'])} AND ticker IN {_inlist(p['tickers'])} "
                f"AND d <= {_q(p['cutoff'])}) {latest}")
    if t == "L3_two_firm_change":
        return (f"WITH r AS ({r}), s AS (SELECT * FROM r WHERE ticker = {_q(p['ticker'])} AND firm IN {_inlist(p['firms'])} "
                f"AND d BETWEEN {_q(p['window_start'])} AND {_q(p['window_end'])}) SELECT evidence_id FROM (SELECT evidence_id, "
                "ROW_NUMBER() OVER (PARTITION BY hist ORDER BY d) AS a, ROW_NUMBER() OVER (PARTITION BY hist ORDER BY d DESC) AS z FROM s) "
                "WHERE a = 1 OR z = 1")
    if t == "L1_filing_lookup":
        series = p["series"]
        return (f'WITH r AS ({r}) SELECT evidence_id FROM r WHERE accn = {_q(p["accession"])} AND item = {_q(p["item"])} '
                f'AND start = {_q(series[4])} AND "end" = {_q(series[5])}')
    if t == "L2_latest_two_companies":
        return (f"WITH r AS ({r}), s AS (SELECT * FROM r WHERE cik IN {_inlist(p['ciks'])} AND item = {_q(p['item'])} AND {annual} "
                f"AND strftime('%Y', \"end\") = {_q(p['fy'])} AND d <= {_q(p['cutoff'])}) {latest}")
    if t == "L3_two_metric_growth":
        years = _inlist([p["fy_start"], p["fy_end"]])
        return (f"WITH r AS ({r}), s AS (SELECT * FROM r WHERE cik = {_q(p['cik'])} AND item IN {_inlist(p['items'])} AND {annual} "
                f"AND strftime('%Y', \"end\") IN {years} AND d <= {_q(p['cutoff'])}) {latest}")
    raise KeyError(t)


ORACLE_TEMPLATES = {"L1_report_lookup", "L2_latest_two_tickers", "L3_two_firm_change", "L1_filing_lookup",
                    "L2_latest_two_companies", "L3_two_metric_growth"}


def check_worked_queries(examples: list[dict], args: argparse.Namespace) -> int:
    """Execute the worked-example SQL on the real records; the IDs must equal what the md reports (None = error)."""
    by_id, checked = {example["example_id"]: example for example in examples}, 0
    for example_id, condition, query, expected in WORKED_QUERIES:
        if example_id not in by_id:
            continue
        connection, readable, _ = database_for(by_id[example_id], condition)
        outcome = execute_sql(connection, query, allowed_tables=readable, timeout=args.sql_timeout,
                              max_rows=args.max_result_rows, need_evidence_id=True)
        connection.close()
        if expected is None:
            require(outcome.outcome == "execution_error", f"{example_id} {condition}: expected an SQL error")
        else:
            require(outcome.outcome in ("ok", "no_rows") and sorted(outcome.ids) == sorted(expected),
                    f"{example_id} {condition}: got {outcome.ids or outcome.error}, worked example says {expected}")
        checked += 1
    return checked


def check_oracle(examples: list[dict], args: argparse.Namespace) -> int:
    checked = 0
    for example in examples:
        if example.get("template_id") not in ORACLE_TEMPLATES:
            continue
        for condition in ("3.1_mcp_schema", *KG_CONDITIONS):
            connection, readable, _ = database_for(example, condition)
            outcome = execute_sql(connection, oracle_sql(example, condition in KG_CONDITIONS), allowed_tables=readable,
                                  timeout=60, max_rows=args.max_result_rows, need_evidence_id=True)
            connection.close()
            require(sorted(outcome.ids) == sorted(example["golden_evidence_ids"]),
                    f"Oracle query on {example['example_id']} {condition} returned {outcome.ids or outcome.error}")
            checked += 1
    return checked


def self_test(args: argparse.Namespace) -> int:
    edgar = DOMAINS["edgar"]
    base = {"entity_name": "A", "ticker": "AAA", "cik": "1", "item": "revenue", "concept": "Revenues", "taxonomy": "us-gaap",
            "unit": "USD", "start": "2020-01-01", "end": "2020-12-31", "form": "10-K", "val": 1}
    rows = [dict(base, evidence_id="e_1", accn="a1", filed="2021-02-01"), dict(base, evidence_id="e_2", accn="a2", filed="2022-02-01"),
            dict(base, evidence_id="e_3", accn="a3", filed="2022-02-01"), dict(base, evidence_id="e_4", accn="a4", filed="2023-02-01")]
    temporal = build_graph(rows, edgar, "3.4_kg_temporal")
    require(temporal["NEXT"][1] == [("e_1", "e_2"), ("e_1", "e_3"), ("e_2", "e_4"), ("e_3", "e_4")], "NEXT edges wrong")
    require(temporal["SAME_DATE"][1] == [("e_2", "e_3"), ("e_3", "e_2")], "SAME_DATE edges wrong")
    valid = {row[0]: row[-1] for row in build_graph(rows, edgar, "3.5_kg_valid_time")["Evidence"][1]}
    require(valid == {"e_1": "2022-02-01", "e_2": "2023-02-01", "e_3": "2023-02-01", "e_4": None}, "valid_to wrong")
    require("NEXT" not in build_graph(rows, edgar, "3.3_kg_traditional"), "3.3 must not contain temporal edges")
    require(node_id("Firm", ["Barclays"]) == "Firm:cf2916f647", "node_id hashing changed")
    connection = flat_database(rows, edgar)
    timeout = execute_sql(connection, "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r) "
                                      "SELECT evidence_id FROM evidence, r", allowed_tables={"evidence"}, timeout=0.2,
                          max_rows=10, need_evidence_id=True)
    require(timeout.outcome == "bad_result_shape" or timeout.error_kind == "timeout", f"Runaway query not stopped: {timeout}")
    require(execute_sql(connection, "SELECT ticker FROM evidence", allowed_tables={"evidence"}, timeout=1, max_rows=10,
                        need_evidence_id=True).outcome == "bad_result_shape", "Missing evidence_id column accepted")
    connection.close()
    if args.input:  # optional: --self-test --input edgar.parquet runs the worked-example SQL on the real records
        examples = load_examples(args.input)
        print(f"Worked-example SQL matches the md for {check_worked_queries(examples, args)} query(ies)")
        print(f"Oracle queries return exactly the gold IDs in {check_oracle(examples, args)} (example, database) checks"
              " - every field visible")
        view = argparse.Namespace(**{**vars(args), "show_hidden_fields": False, "no_value_vocabulary": False})
        hidden = configure_domains(examples, None, view)  # v7 contract: EDGAR concept hidden, item codes listed
        try:
            print(f"Oracle queries return exactly the gold IDs in {check_oracle(examples, args)} (example, database) checks"
                  f" - hidden fields removed {({k: v['hidden'] for k, v in hidden.items()})}")
            edgar_view = DOMAINS["edgar"]
            for condition in CONDITIONS:
                prompt = (mcp_system(edgar_view, condition, SEMANTIC_MODELS) if condition in MCP_CONDITIONS
                          else kg_system(edgar_view, condition))
                require("concept" not in prompt.replace("concepts", ""), f"{condition}: hidden field in the prompt")
                require("selling_general_and_administrative_expense" in prompt or examples[0]["domain"] != "edgar",
                        f"{condition}: item vocabulary missing")
        finally:
            reset_domains()
    with tempfile.TemporaryDirectory() as directory:
        args.input = None
        self_test_harness(METHOD, args, Path(directory))
    print("Tier 3 self-test passed")
    return EXIT_OK


if __name__ == "__main__":
    main_for(METHOD, self_test, __doc__)
