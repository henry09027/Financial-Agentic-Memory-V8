#!/usr/bin/env python3
"""Shared harness for the FinPIT three-tier retrieval benchmark.

Imported by:
    finpit_tier1_data_in_prompt.py   1.1 full context random order, 1.2 full context chronological
    finpit_tier2_data_on_demand.py   2.1 BM25 pool (2x gold) + LLM reader, 2.2 exploratory agent (capped preview)
    finpit_tier3_metadata_only.py    3.1 MCP schema, 3.2 MCP + YAML, 3.3 KG traditional, 3.4 KG temporal, 3.5 KG valid time

Input: broker.parquet / edgar.parquet as uploaded (one row per example; evidence_list is a JSON string;
golden_evidence_ids and the six *_distractor_ids columns are lists). No metadata sidecar is needed:
the evidence layout of each domain is defined in DOMAINS below.

One definition of: data loading and balanced selection, vLLM backend (batched; default batch 256),
CPU fake backend, output parsing, scoring, distractor-category attribution, a sandboxed SQLite executor,
resumable results, and the summary tables.

Run directory (default artifacts/results/<input stem>/<tier>/<model>_t<T>_s<seed>[_perlevelN][_fake]/):
    run.log            log of every session
    run_config.json    configuration + fingerprint (resume refuses a changed configuration)
    run_metadata.json  status (running / complete / interrupted / failed) and runtime info
    results.jsonl      append-only, one full record per (example, condition) - the resume source
    results.csv        flat view: metrics, categories, tokens, seconds, FULL LLM input and output
    summary.csv/json   one row per condition x {overall, difficulty, context_size, difficulty x context_size}

Scoring: predictions are deduplicated in order. accuracy = exact set match with the gold IDs;
precision / recall / F1 per item, then averaged (macro). A failed pipeline (unparseable output, SQL error,
context overflow, ...) predicts nothing and scores 0. Every predicted ID is attributed to gold, one of the
dataset's distractor categories (stale, look_ahead = forward-looking, same_company, same_broker /
same_item = same broker or line item, random) or "invalid" (not in the context: a hallucinated ID).

Time: time_seconds = llm_seconds + tool_seconds per item. llm_seconds is the wall time of each generation
batch divided by the number of requests in it (amortized: it sums to the generation wall time of the run).
tool_seconds is local work (BM25, graph build, SQL, agent tools). llm_latency_seconds is the vLLM
per-request engine latency when the engine reports it (queueing included), else null - never estimated.
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from dataclasses import dataclass, field, replace
import hashlib
from importlib import metadata as importlib_metadata
import json
import logging
import math
import os
from pathlib import Path
import platform
import random
import re
import signal
import sqlite3
import statistics
import sys
import time
from typing import Any, Callable

EXIT_OK, EXIT_ERROR, EXIT_INTERRUPTED = 0, 1, 130
DEFAULT_SEED = 42
DEFAULT_BATCH_SIZE = 256
DEFAULT_MODEL = "Qwen/Qwen3.5-4B"
PINNED_REVISIONS = {DEFAULT_MODEL: "851bf6e806efd8d0a36b00ddf55e13ccb7b8cd0a"}
MODEL_NAMES = {
    "Gemma 4 (E4B)": "google/gemma-4-E4B-it",
    "Gemma 4 (12B)": "google/gemma-4-12B-it",
    "Gemma 4 (26B-A4B)": "google/gemma-4-26B-A4B-it",
    "Qwen3.5 (4B)": "Qwen/Qwen3.5-4B",
    "Qwen3.5 (9B)": "Qwen/Qwen3.5-9B",
    "Qwen3.5 (27B)": "Qwen/Qwen3.5-27B",
    "Phi 4-mini (3.8B)": "microsoft/Phi-4-mini-instruct",
    "Phi 4 (14B)": "microsoft/phi-4",
}
ARTIFACTS_DIR = Path(__file__).resolve().parent / "artifacts"
LOG = logging.getLogger("finpit")


class FinpitError(RuntimeError):
    """A configuration or data problem that stops the run."""


class Interrupted(Exception):
    pass


def require(condition: bool, message: str) -> None:
    if not condition:
        raise FinpitError(message)


def stable_hash(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


# ---------------------------------------------------------------------------
# Domains: evidence layout, flat SQL table (worked examples 3.A), prompt column notes (3.C), RAG text (3.D)
# ---------------------------------------------------------------------------
PREAMBLE_MARKER = "do not compute the answer. "


@dataclass(frozen=True)
class Domain:
    name: str
    date_field: str
    field_order: tuple[str, ...]          # record field order shown to models (worked examples, section 4)
    history_key: tuple[str, ...]          # all versions of one figure / one firm's reports on one ticker
    rag_fields: tuple[str, ...]           # 3.D serialization order (evidence_id excluded)
    ddl: str                              # 3.A, exactly as shown to the model
    column_types: dict[str, str]          # SQLite types of the flat table
    columns_text: str                     # 3.C {columns}
    notes_text: str                       # 3.C {notes}
    distinct_columns: tuple[str, ...]     # 2.2 distinct_values() allow-list
    group_label: Callable[[dict], str]    # 1.2 group header
    hidden: tuple[str, ...] = ()          # stored fields never shown to a model (benchmark evidence_schema)
    vocabulary: tuple[tuple[str, tuple[str, ...]], ...] = ()  # (field, every value in the input file)


DOMAINS: dict[str, Domain] = {
    "broker": Domain(
        name="broker", date_field="date",
        field_order=("evidence_id", "date", "firm", "ticker", "priorPriceTarget", "currentPriceTarget"),
        history_key=("firm", "ticker"),
        rag_fields=("date", "firm", "ticker", "priorPriceTarget", "currentPriceTarget"),
        ddl="""CREATE TABLE evidence (
  evidence_id        TEXT PRIMARY KEY,
  date               TEXT,   -- report date, ISO YYYY-MM-DD
  firm               TEXT,   -- brokerage firm that issued the report
  ticker             TEXT,   -- stock ticker the report is about
  priorPriceTarget   REAL,   -- price target before this report
  currentPriceTarget REAL    -- price target set by this report
);""",
        column_types={"evidence_id": "TEXT", "date": "TEXT", "firm": "TEXT", "ticker": "TEXT",
                      "priorPriceTarget": "REAL", "currentPriceTarget": "REAL"},
        columns_text="""evidence_id: unique ID of the report
date: report date (ISO YYYY-MM-DD)
firm: brokerage firm that issued the report
ticker: stock ticker the report covers
priorPriceTarget: target before this report
currentPriceTarget: target set by this report""",
        notes_text="""Each row is one analyst price-target report. A firm's reports on one
ticker form a history ordered by date.""",
        distinct_columns=("firm", "ticker", "date"),
        group_label=lambda row: f"{row['firm']} / {row['ticker']}",
    ),
    "edgar": Domain(
        name="edgar", date_field="filed",
        field_order=("evidence_id", "entity_name", "ticker", "cik", "item", "concept", "taxonomy", "unit", "start",
                     "end", "form", "accn", "filed", "val"),
        history_key=("cik", "taxonomy", "concept", "unit", "start", "end"),
        rag_fields=("entity_name", "ticker", "cik", "item", "concept", "taxonomy", "unit", "start", "end", "form",
                    "accn", "filed", "val"),
        ddl="""CREATE TABLE evidence (
  evidence_id TEXT PRIMARY KEY,
  cik         TEXT,   -- SEC Central Index Key of the company
  ticker      TEXT,   -- stock ticker
  entity_name TEXT,   -- company name
  taxonomy    TEXT,   -- XBRL taxonomy, e.g. us-gaap
  concept     TEXT,   -- XBRL concept name
  item        TEXT,   -- benchmark metric name
  unit        TEXT,   -- unit of val, e.g. USD
  start       TEXT,   -- period start, ISO YYYY-MM-DD
  "end"       TEXT,   -- period end, ISO YYYY-MM-DD
  form        TEXT,   -- 10-K, 10-K/A, 10-Q or 10-Q/A
  accn        TEXT,   -- accession number of the filing
  filed       TEXT,   -- filing date, ISO YYYY-MM-DD
  val         REAL    -- reported value, in unit
);""",
        column_types={"evidence_id": "TEXT", "cik": "TEXT", "ticker": "TEXT", "entity_name": "TEXT",
                      "taxonomy": "TEXT", "concept": "TEXT", "item": "TEXT", "unit": "TEXT", "start": "TEXT",
                      "end": "TEXT", "form": "TEXT", "accn": "TEXT", "filed": "TEXT", "val": "REAL"},
        columns_text="""evidence_id: unique ID of the record
cik: SEC Central Index Key of the company
ticker, entity_name: company ticker and name
taxonomy, concept: XBRL taxonomy and concept of the value
item: benchmark metric name
unit: unit of val
start, end: reporting period
form: filing form type
accn: accession number of the filing
filed: filing date
val: reported value""",
        notes_text="""Each row is one value of one metric for one company and one period, as
reported in one filing. The same company, metric, unit and period can be
reported in several filings with different values; each is a version.""",
        distinct_columns=("ticker", "entity_name", "cik", "item", "unit", "form", "accn", "start", "end", "filed"),
        group_label=lambda row: f"{row['ticker']} / {row['item']} / {row['start']}..{row['end']}",
    ),
}

# Distractor categories reported in the summary: report name -> parquet columns (stale / look-ahead /
# same company / same broker or line item / random). The columns partition distractor_ids exactly.
CATEGORIES: dict[str, tuple[str, ...]] = {
    "stale": ("stale_distractor_ids",),
    "forward_looking": ("look_ahead_distractor_ids",),
    "same_company": ("same_company_distractor_ids",),
    "same_broker_item": ("same_broker_distractor_ids", "same_item_distractor_ids"),
    "random": ("random_distractor_ids",),
}
DIAGNOSTIC_CATEGORY_NAMES = {"stale": "stale", "look_ahead": "forward_looking", "same_company": "same_company",
                             "same_broker": "same_broker_item", "same_item": "same_broker_item", "random": "random"}

# ---------------------------------------------------------------------------
# Field visibility and value vocabularies (per run; applied to every model-facing text, table and graph)
# ---------------------------------------------------------------------------
FULL_DOMAINS: dict[str, Domain] = dict(DOMAINS)   # worked-example definitions, every field visible
# fam-benchmark-v4 (v7) evidence_schema: EDGAR concept is stored but visible = false. Used when no metadata sidecar
# is found next to the input. Within every v7 example item <-> concept is 1:1 per (cik, taxonomy, unit, start, end),
# so item replaces concept wherever a history key needs it.
DEFAULT_HIDDEN = {"edgar": ("concept",)}
SUBSTITUTES = {"concept": "item"}
VOCABULARY_FIELDS = {"edgar": ("item",)}            # categorical code columns whose values a schema-only model can't guess
COLUMN_TEXT_WHEN_HIDDEN = {("taxonomy", "concept"): "taxonomy: XBRL taxonomy of the value"}


def domain_view(domain: Domain, hidden: set[str], vocabulary: dict[str, list[str]]) -> Domain:
    """The domain as a model may see it: hidden fields removed (history keys use their substitute), and each
    vocabulary field's complete value list appended to its column description."""
    hidden = {name for name in hidden if name in domain.field_order and name != "evidence_id"}
    keep = lambda names: tuple(name for name in names if name not in hidden)  # noqa: E731
    history = tuple(dict.fromkeys(SUBSTITUTES.get(name, name) if name in hidden else name for name in domain.history_key))
    require(not set(history) & hidden, f"No visible substitute for hidden history-key fields of {domain.name}")
    ddl = "\n".join(line for line in domain.ddl.splitlines()
                    if not (line.strip() and line.split()[0].strip('"') in hidden and line.startswith("  ")))
    lines = []
    for line in domain.columns_text.splitlines():
        names = tuple(name.strip() for name in line.split(":", 1)[0].split(","))
        if not set(names) & hidden:
            lines.append(line)
        elif keep(names):
            lines.append(COLUMN_TEXT_WHEN_HIDDEN.get(names, f"{', '.join(keep(names))}:{line.split(':', 1)[1]}"))
    for name, values in vocabulary.items():
        lines = [line + f"; the value is exactly one of: {', '.join(values)}" if line.split(":", 1)[0] == name else line
                 for line in lines]
    return replace(domain, field_order=keep(domain.field_order), history_key=history, rag_fields=keep(domain.rag_fields),
                   ddl=ddl, column_types={k: v for k, v in domain.column_types.items() if k not in hidden},
                   columns_text="\n".join(lines), distinct_columns=keep(domain.distinct_columns),
                   hidden=tuple(sorted(hidden)), vocabulary=tuple((k, tuple(v)) for k, v in vocabulary.items()))


def read_benchmark_metadata(path: Path) -> tuple[dict | None, Path | None]:
    """{key: value} of the 'benchmark' artifact in the metadata sidecar next to the input, if there is one."""
    path = Path(path)
    for candidate in (path.with_name(path.stem + "_metadata.parquet"), path.with_name(path.stem + ".metadata.parquet")):
        if candidate.is_file():
            try:
                import pyarrow.parquet as pq
            except ImportError as error:
                raise FinpitError("Reading the metadata sidecar needs pyarrow") from error
            rows = pq.read_table(candidate).to_pylist()
            values = {}
            for row in rows:
                if row.get("artifact") == "benchmark":
                    try:
                        values[row["key"]] = json.loads(row["value"]) if isinstance(row["value"], str) else row["value"]
                    except ValueError:
                        values[row["key"]] = row["value"]
            return values, candidate
    return None, None


def configure_domains(examples: list[dict], input_path: Path | None, args: argparse.Namespace) -> dict:
    """Set the run's domain views; returns a description that goes into the run fingerprint and run_config.json."""
    metadata, source = read_benchmark_metadata(input_path) if input_path else (None, None)
    hidden_by_domain = {name: set(DEFAULT_HIDDEN.get(name, ())) for name in FULL_DOMAINS}
    origin = {name: "built-in v7 default" for name in FULL_DOMAINS}
    if metadata and isinstance(metadata.get("evidence_schema"), dict):
        schema = metadata["evidence_schema"]
        name = schema.get("domain")
        if name in FULL_DOMAINS:
            hidden_by_domain[name] = {field["name"] for field in schema.get("fields", []) if field.get("visible") is False}
            origin[name] = f"evidence_schema in {source.name}"
    elif input_path:
        LOG.warning("No metadata sidecar next to %s; using the built-in v7 visibility (EDGAR concept hidden)", input_path)
    if getattr(args, "show_hidden_fields", False):
        hidden_by_domain, origin = {name: set() for name in FULL_DOMAINS}, {name: "--show-hidden-fields" for name in FULL_DOMAINS}
    description = {}
    for name, domain in FULL_DOMAINS.items():
        vocabulary = {}
        if not getattr(args, "no_value_vocabulary", False):
            for field_name in VOCABULARY_FIELDS.get(name, ()):
                values = {str(row.get(field_name)) for example in examples if example.get("domain") == name
                          for row in example.get("evidence_list") or [] if isinstance(row, dict) and row.get(field_name) is not None}
                if values:
                    vocabulary[field_name] = sorted(values)
        DOMAINS[name] = domain_view(domain, hidden_by_domain[name], vocabulary)
        description[name] = {"hidden": sorted(DOMAINS[name].hidden), "history_key": list(DOMAINS[name].history_key),
                             "vocabulary": vocabulary, "visibility_source": origin[name]}
    return description


def reset_domains() -> None:
    DOMAINS.update(FULL_DOMAINS)


def domain_of(example: dict) -> Domain:
    name = example.get("domain")
    require(name in DOMAINS, f"Unknown domain {name!r} in example {example.get('example_id')}")
    return DOMAINS[name]


def ordered_record(row: dict, domain: Domain) -> dict:
    """The record with fields in the domain's display order (values exactly as stored)."""
    return {name: row.get(name) for name in domain.field_order}


def question_body(question: str) -> str:
    """The question after the shared rules preamble (RAG query text, worked examples 3.D)."""
    return question.split(PREAMBLE_MARKER, 1)[1] if PREAMBLE_MARKER in question else question


# ---------------------------------------------------------------------------
# Lexical retrieval shared by Tier 1 (R.1, R.2) and Tier 2 (2.1); worked examples 3.D and Appendix B
# ---------------------------------------------------------------------------
_WORD = re.compile(r"\w+")
_SKLEARN_TOKEN = re.compile(r"(?u)\b\w\w+\b")


def record_text(row: dict, domain: Domain) -> str:
    """3.D: 'field: value' pairs joined by '; ', without evidence_id (values as stored: 92.0, 3185000)."""
    return "; ".join(f"{name}: {row.get(name)}" for name in domain.rag_fields)


def bm25_tokenize(text: str) -> list[str]:
    """Lowercase \\w+ (2015-03-17 -> 2015, 03, 17; share_based_compensation stays one token)."""
    return _WORD.findall(text.lower())


def bm25_okapi(query: list[str], documents: list[list[str]], k1: float = 1.5, b: float = 0.75,
               epsilon: float = 0.25) -> list[float]:
    """rank_bm25.BM25Okapi.get_scores: idf = ln(N - n + .5) - ln(n + .5); negative idf -> epsilon x mean idf."""
    count = len(documents)
    lengths = [len(document) for document in documents]
    average = sum(lengths) / count
    frequencies = [Counter(document) for document in documents]
    df = Counter(term for frequency in frequencies for term in frequency)
    idf, negative = {}, []
    for term, value in df.items():
        idf[term] = math.log(count - value + 0.5) - math.log(value + 0.5)
        if idf[term] < 0:
            negative.append(term)
    floor = epsilon * (sum(idf.values()) / len(idf)) if idf else 0.0
    for term in negative:
        idf[term] = floor
    scores = [0.0] * count
    for term in query:  # repeated query terms count repeatedly
        weight = idf.get(term) or 0.0
        for index, frequency in enumerate(frequencies):
            tf = frequency.get(term, 0)
            scores[index] += weight * (tf * (k1 + 1) / (tf + k1 * (1 - b + b * lengths[index] / average)))
    return scores


def tfidf_cosine(query: str, documents: list[str]) -> list[float]:
    """scikit-learn TfidfVectorizer() defaults fitted on the documents: lowercase, tokens of 2+ word characters,
    raw tf, smooth idf = ln((1 + N) / (1 + df)) + 1, L2-normalized rows; score = cosine with the query vector."""
    tokens = [Counter(_SKLEARN_TOKEN.findall(document.lower())) for document in documents]
    df = Counter(term for counts in tokens for term in counts)
    idf = {term: math.log((1 + len(documents)) / (1 + value)) + 1.0 for term, value in df.items()}

    def vector(counts: Counter) -> dict[str, float]:
        weights = {term: tf * idf[term] for term, tf in counts.items() if term in idf}
        norm = math.sqrt(sum(weight * weight for weight in weights.values()))
        return {term: weight / norm for term, weight in weights.items()} if norm else {}
    query_vector = vector(Counter(_SKLEARN_TOKEN.findall(query.lower())))
    return [sum(weight * document.get(term, 0.0) for term, weight in query_vector.items())
            for document in map(vector, tokens)]


def rank_order(scores: list[float]) -> list[int]:
    """Positions by descending score; ties keep the stored record order (stable)."""
    return sorted(range(len(scores)), key=lambda index: -scores[index])


def history_tuple(row: dict, domain: Domain) -> tuple:
    return tuple("" if row.get(name) is None else str(row.get(name)) for name in domain.history_key)


# ---------------------------------------------------------------------------
# Data loading and selection
# ---------------------------------------------------------------------------
LIST_COLUMNS = ("golden_evidence_ids", "distractor_ids", "entity_ciks", *sorted({c for cols in CATEGORIES.values() for c in cols}))


def load_examples(path: Path) -> list[dict]:
    """Parquet (pyarrow), JSON Lines or a JSON list. evidence_list is decoded from its JSON string."""
    path = Path(path)
    require(path.is_file(), f"Input not found: {path}")
    if path.suffix == ".parquet":
        try:
            import pyarrow.parquet as pq
        except ImportError as error:
            raise FinpitError("Reading parquet needs pyarrow (pip install -r requirements-gpu.txt)") from error
        rows = pq.read_table(path).to_pylist()
    elif path.suffix == ".jsonl":
        with path.open(encoding="utf-8") as handle:
            rows = [json.loads(line) for line in handle if line.strip()]
    else:
        rows = json.loads(path.read_text(encoding="utf-8"))
        rows = rows.get("examples", rows) if isinstance(rows, dict) else rows
    examples, seen = [], set()
    for index, row in enumerate(rows):
        row = dict(row)
        identifier = row.get("example_id")
        require(isinstance(identifier, str) and identifier not in seen, f"Missing or duplicate example_id at row {index}")
        seen.add(identifier)
        if isinstance(row.get("evidence_list"), str):
            row["evidence_list"] = json.loads(row["evidence_list"])
        for name in LIST_COLUMNS:
            if row.get(name) is None:
                row[name] = []
            else:
                row[name] = list(row[name])
        row.setdefault("base_id", identifier)
        examples.append(row)
    require(examples, f"No examples in {path}")
    return examples


def validate_example(example: dict) -> None:
    domain = domain_of(example)
    require(isinstance(example.get("question"), str) and example["question"].strip(), "Question must be a nonempty string")
    evidence, gold = example.get("evidence_list"), example.get("golden_evidence_ids")
    require(isinstance(evidence, list) and evidence, "evidence_list must be a nonempty list")
    ids = set()
    for row in evidence:
        require(isinstance(row, dict), "Every evidence record must be an object")
        missing = [name for name in domain.field_order if name not in row]
        require(not missing, f"Evidence record lacks fields {missing}")
        require(isinstance(row["evidence_id"], str) and row["evidence_id"] not in ids, "Missing or duplicate evidence_id")
        ids.add(row["evidence_id"])
    require(isinstance(gold, list) and gold and len(gold) == len(set(gold)) and set(gold) <= ids,
            "golden_evidence_ids must be unique members of the evidence list")


def category_map(example: dict) -> dict[str, str]:
    """evidence_id -> 'gold' or a report category; unlabelled distractors fall back to diagnostics."""
    mapping = {identifier: "gold" for identifier in example.get("golden_evidence_ids") or []}
    for category, columns in CATEGORIES.items():
        for column in columns:
            for identifier in example.get(column) or []:
                mapping.setdefault(identifier, category)
    try:
        diagnostics = example.get("diagnostics")
        diagnostics = json.loads(diagnostics) if isinstance(diagnostics, str) else (diagnostics or {})
        for identifier, name in (diagnostics.get("distractor_categories") or {}).items():
            mapping.setdefault(identifier, DIAGNOSTIC_CATEGORY_NAMES.get(name, "other"))
    except (ValueError, AttributeError):
        pass
    for row in example.get("evidence_list") or []:
        if isinstance(row, dict) and isinstance(row.get("evidence_id"), str):
            mapping.setdefault(row["evidence_id"], "other")
    return mapping


def select_examples(examples: list[dict], args: argparse.Namespace) -> tuple[list[dict], str]:
    pool = examples
    if args.example_ids:
        wanted = set(args.example_ids)
        pool = [example for example in pool if example["example_id"] in wanted]
        require(len(pool) == len(wanted), f"Unknown --example-ids: {sorted(wanted - {e['example_id'] for e in pool})}")
    if args.difficulties:
        pool = [example for example in pool if example.get("difficulty") in set(args.difficulties)]
    if args.context_sizes:
        pool = [example for example in pool if example.get("context_size") in set(args.context_sizes)]
    require(pool, "No examples match the selection filters")
    policy = "all examples matching the filters"
    if args.per_level:
        chosen = []
        for level in sorted({example.get("difficulty") for example in pool}, key=str):
            bases: dict[str, list[dict]] = {}
            for example in pool:
                if example.get("difficulty") == level:
                    bases.setdefault(example["base_id"], []).append(example)
            order = sorted(bases, key=lambda base: stable_hash([args.split_seed, "base", base]))
            require(len(order) >= args.per_level, f"Only {len(order)} base questions at difficulty {level}")
            used: dict[Any, int] = {}
            for base in order[:args.per_level]:
                fewest = min(used.get(example.get("context_size"), 0) for example in bases[base])
                variant = min((example for example in bases[base] if used.get(example.get("context_size"), 0) == fewest),
                              key=lambda example: stable_hash([args.split_seed, "variant", example["example_id"]]))
                used[variant.get("context_size")] = used.get(variant.get("context_size"), 0) + 1
                chosen.append(variant)
        pool = chosen
        policy = (f"{args.per_level} distinct base questions per difficulty (hash-ranked by --split-seed), one context "
                  "variant per base, balancing context sizes")
    if args.limit:
        pool = pool[:args.limit]
        policy += f"; first {args.limit}"
    return pool, policy


# ---------------------------------------------------------------------------
# Output parsing
# ---------------------------------------------------------------------------
GEMMA_CHANNEL = re.compile(r"thought[ \t]*\n")
FENCE = re.compile(r"```[A-Za-z0-9_-]*[ \t]*\n?([\s\S]*?)\s*```")


class OutputError(ValueError):
    """A model output that cannot be used. kind: json_parse_error, json_shape_error, unfinished_reasoning,
    sql_output_error, agent_protocol_error."""

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


def final_answer_text(raw: str, thinking: bool) -> tuple[str, bool]:
    """Text after the last </think>; one wrapping Markdown fence is format noise and is removed (and recorded)."""
    text = (raw or "").strip()
    if "<|channel>" in text or "<channel|>" in text:  # Gemma 4 thinking, decoded with special tokens kept
        text = text.replace("<|channel>", "<think>").replace("<channel|>", "</think>")
        text = re.sub(r"(?:<turn\|>|<eos>)+\s*$", "", text).strip()
    marker = GEMMA_CHANNEL.match(text)
    if marker:  # Gemma 4 thinking-channel label left after vLLM strips <|channel>/<channel|> (empty thought)
        text = text[marker.end():].strip()
    if "</think>" in text:
        text = text.rsplit("</think>", 1)[1].strip()
    elif thinking or "<think>" in text:
        raise OutputError("unfinished_reasoning", "No completed final answer after reasoning")
    match = FENCE.fullmatch(text)
    if match:
        return match.group(1).strip(), True
    return text, bool(marker)


def strict_json(text: str) -> Any:
    def reject_constant(value):
        raise ValueError("Non-JSON numeric constant: " + value)
    try:
        return json.loads(text, parse_constant=reject_constant)
    except ValueError as error:
        raise OutputError("json_parse_error", f"Invalid JSON: {error}") from error


def parse_id_list(text: str) -> list[str]:
    value = strict_json(text)
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise OutputError("json_shape_error", "Expected a JSON array of evidence_id strings")
    return value


def extract_sql(raw: str, thinking: bool) -> tuple[str, bool]:
    """The model's SQL statement (no repair): text after reasoning, one fence removed, must start SELECT/WITH."""
    text, fenced = final_answer_text(raw, thinking)
    if not re.match(r"^(SELECT|WITH)\b", text, re.I):
        raise OutputError("sql_output_error", "Expected a single SELECT or WITH statement")
    return text, fenced


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------
def post_cutoff_ids(example: dict) -> set[str] | None:
    """v7: every record dated after the question's as-of cutoff (never gold, whatever its category); None if absent."""
    diagnostics = example.get("diagnostics")
    try:
        diagnostics = json.loads(diagnostics) if isinstance(diagnostics, str) else (diagnostics or {})
    except ValueError:
        return None
    ids = diagnostics.get("post_cutoff_ids") if isinstance(diagnostics, dict) else None
    return set(ids) if isinstance(ids, list) else None


def score_predictions(predicted: list[str], example: dict, success: bool) -> dict:
    gold = list(example.get("golden_evidence_ids") or [])
    predicted = list(dict.fromkeys(predicted)) if success else []
    categories = category_map(example)
    actual, gold_set = set(predicted), set(gold)
    hits = len(actual & gold_set)
    precision = hits / len(actual) if actual else 0.0
    recall = hits / len(gold_set) if gold_set else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    counts = {name: 0 for name in [*CATEGORIES, "other", "invalid"]}
    for identifier in actual - gold_set:
        counts[categories.get(identifier, "invalid")] += 1
    present = {name: 0 for name in CATEGORIES}
    for category in categories.values():
        if category in present:
            present[category] += 1
    post_cutoff = post_cutoff_ids(example)
    return {"exact_match": bool(success and actual == gold_set), "precision": precision, "recall": recall, "f1": f1,
            "post_cutoff_count": None if post_cutoff is None else len(actual & post_cutoff),
            "post_cutoff_in_context": None if post_cutoff is None else len(post_cutoff),
            "predicted_count": len(actual), "gold_count": len(gold_set), "hits": hits,
            "missed_ids": sorted(gold_set - actual), "extra_ids": sorted(actual - gold_set),
            "category_counts": counts, "categories_in_context": present}


# ---------------------------------------------------------------------------
# Backends
# ---------------------------------------------------------------------------
def _number(value) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0 else None


def request_latency(response) -> tuple[float | None, str | None]:
    """Per-request engine latency: vLLM V0 RequestMetrics (finished - arrival) or V1 stats (last token - queued)."""
    metrics = getattr(response, "metrics", None)
    if metrics is None:
        return None, None
    arrival, finished = _number(getattr(metrics, "arrival_time", None)), _number(getattr(metrics, "finished_time", None))
    if arrival is not None and finished is not None and finished >= arrival:
        return finished - arrival, "vllm_request_metrics"
    queued, last = _number(getattr(metrics, "queued_ts", None)), _number(getattr(metrics, "last_token_ts", None))
    if queued is not None and last is not None and last >= queued:
        return last - queued, "vllm_v1_request_stats"
    return None, None


def new_call(messages: list[dict]) -> dict:
    return {"status": None, "messages": messages, "input_text": None, "output_text": None, "input_tokens": None,
            "output_tokens": None, "finish_reason": None, "engine_latency_seconds": None, "latency_source": None,
            "llm_seconds": None, "batch_wall_seconds": None, "batch_requests": None, "error": None}


MODEL_LENGTH_LIMIT = re.compile(r"greater than the derived max_model_len \(max_position_embeddings=([0-9.]+)")


class VLLMBackend:
    """One in-process engine; whole batches are submitted and continuously batched on the GPU(s)."""

    def __init__(self, args: argparse.Namespace):
        os.environ.setdefault("VLLM_WORKER_MULTIPROC_METHOD", "spawn")
        os.environ.setdefault("VLLM_USE_FLASHINFER_SAMPLER", "0")
        try:
            import torch
            from vllm import LLM, SamplingParams
        except ImportError as error:
            raise FinpitError(f"vLLM/torch not importable ({error}); pip install -r requirements-gpu.txt") from error
        require(torch.cuda.is_available() and torch.cuda.device_count() >= args.tensor_parallel_size,
                "Insufficient CUDA devices for the requested tensor parallelism")
        self.args = args
        started = time.perf_counter()
        revision = args.revision
        if Path(args.model).is_dir():
            revision, self.resolved_revision = None, "local-directory"
        else:
            try:
                from huggingface_hub import HfApi
                revision = HfApi().model_info(args.model, revision=args.revision, timeout=30).sha
            except Exception as error:  # noqa: BLE001
                if not re.fullmatch(r"[0-9a-f]{40}", args.revision or ""):
                    raise FinpitError(f"Cannot resolve revision {args.revision!r} ({error}); pass a commit SHA") from error
                LOG.warning("Hugging Face lookup failed (%s); using revision %s from cache", error, args.revision)
            self.resolved_revision = revision
        kwargs = dict(model=args.model, revision=revision, tokenizer_revision=revision, trust_remote_code=False,
                      dtype=args.dtype, seed=args.seed, tensor_parallel_size=args.tensor_parallel_size,
                      gpu_memory_utilization=args.gpu_memory_utilization, max_model_len=args.max_model_len,
                      max_num_seqs=args.max_num_seqs, enforce_eager=args.enforce_eager,
                      enable_prefix_caching=args.prefix_caching, generation_config="vllm",
                      limit_mm_per_prompt={"image": 0, "video": 0}, disable_log_stats=False)
        requested_length = kwargs["max_model_len"]
        for _ in range(5):
            try:
                self.engine = LLM(**kwargs)
                break
            except Exception as error:  # noqa: BLE001 - narrow retries below, anything else re-raised
                limit = MODEL_LENGTH_LIMIT.search(str(error))
                if limit and int(float(limit.group(1))) < kwargs["max_model_len"]:
                    kwargs["max_model_len"] = int(float(limit.group(1)))
                    LOG.warning("%s supports at most %d tokens; --max-model-len %d lowered to %d (longer prompts are "
                                "recorded as context_overflow)", args.model, kwargs["max_model_len"], requested_length,
                                kwargs["max_model_len"])
                    continue
                if not isinstance(error, TypeError):
                    raise
                optional = [key for key in ("limit_mm_per_prompt", "generation_config", "disable_log_stats")
                            if key in str(error) and key in kwargs]
                if not optional:
                    raise
                LOG.warning("This vLLM version rejects %s; retrying without it", optional[0])
                kwargs.pop(optional[0])
        args.max_model_len = kwargs["max_model_len"]  # the effective limit drives the context_overflow checks
        self.SamplingParams = SamplingParams
        self.tokenizer = self.engine.get_tokenizer()
        self.info = {"backend": "vllm", "model": args.model, "requested_revision": args.revision,
                     "requested_max_model_len": requested_length, "effective_max_model_len": kwargs["max_model_len"],
                     "resolved_revision": self.resolved_revision, "load_seconds": time.perf_counter() - started,
                     "engine_kwargs": {key: value for key, value in kwargs.items()},
                     "hardware": [torch.cuda.get_device_name(index) for index in range(torch.cuda.device_count())],
                     "versions": {name: _version(name) for name in ("vllm", "torch", "transformers")}}

    def render(self, messages: list[dict]) -> str:
        return self.tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True,
                                                  enable_thinking=self.args.thinking)

    def _run(self, prompts: list[list[int]], max_tokens: int):
        # Gemma 4 delimits its reasoning with special tokens (<|channel>thought ... <channel|>); keep them so the
        # answer can be split from the thought. Qwen's <think>/</think> survive default decoding, so it's unchanged.
        keep_special = self.args.thinking and bool(re.search(r"(?i)gemma-?4", self.args.model))
        params = self.SamplingParams(temperature=self.args.temperature, max_tokens=max_tokens, seed=self.args.seed,
                                     skip_special_tokens=not keep_special)
        return self.engine.generate([{"prompt_token_ids": ids} for ids in prompts], params, use_tqdm=False)

    @staticmethod
    def _fill(call: dict, response) -> None:
        latency, source = request_latency(response)
        call.update(engine_latency_seconds=latency, latency_source=source or "engine_metrics_missing",
                    input_tokens=len(response.prompt_token_ids or []))
        if not response.outputs:
            call.update(status="generation_error", error={"type": "EmptyCompletion", "message": "No completion"})
            return
        completion = response.outputs[0]
        call.update(output_text=completion.text, output_tokens=len(completion.token_ids),
                    finish_reason=completion.finish_reason,
                    status="truncated" if completion.finish_reason == "length" else "ok")

    def generate(self, messages_list: list[list[dict]], max_tokens: int) -> list[dict]:
        calls, runnable = [new_call(messages) for messages in messages_list], []
        for index, messages in enumerate(messages_list):
            try:
                text = self.render(messages)
                ids = list(self.tokenizer(text, add_special_tokens=False)["input_ids"])
            except Exception as error:  # noqa: BLE001
                calls[index].update(status="generation_error", error={"type": type(error).__name__,
                                                                      "message": f"Chat template/tokenization failed: {error}"})
                continue
            calls[index].update(input_text=text, input_tokens=len(ids))
            if len(ids) + max_tokens > self.args.max_model_len:
                calls[index].update(status="context_overflow", error={
                    "type": "ContextOverflow",
                    "message": f"{len(ids)} prompt + {max_tokens} output tokens > --max-model-len {self.args.max_model_len}; never truncated"})
            else:
                runnable.append((index, ids))
        started = time.perf_counter()
        if runnable:
            try:
                responses = self._run([ids for _, ids in runnable], max_tokens)
                require(len(responses) == len(runnable), "vLLM returned an unexpected number of responses")
                for (index, _), response in zip(runnable, responses):
                    self._fill(calls[index], response)
            except Exception as error:  # noqa: BLE001 - isolate one bad request (or OOM) from the batch
                LOG.warning("Batch of %d failed (%s: %s); retrying one request at a time", len(runnable),
                            type(error).__name__, error)
                failures = 0
                for index, ids in runnable:
                    try:
                        self._fill(calls[index], self._run([ids], max_tokens)[0])
                    except Exception as single:  # noqa: BLE001
                        failures += 1
                        calls[index].update(status="generation_error",
                                            error={"type": type(single).__name__, "message": str(single)[:500]})
                if failures == len(runnable):
                    raise FinpitError("Every request failed individually; the engine is unusable") from error
        _amortize(calls, [index for index, _ in runnable], time.perf_counter() - started)
        return calls


class FakeBackend:
    """CPU stand-in for --backend fake / --self-test: a deterministic responder; tokens ~ characters / 4."""

    def __init__(self, args: argparse.Namespace, responder: Callable[[list[dict], int], str]):
        self.args, self.responder, self.calls = args, responder, 0
        self.info = {"backend": "fake", "model": "fake", "resolved_revision": "fake"}

    @staticmethod
    def render(messages: list[dict]) -> str:
        return "\n".join(f"<|{message['role']}|>\n{message['content']}" for message in messages) + "\n<|assistant|>\n"

    def generate(self, messages_list: list[list[dict]], max_tokens: int) -> list[dict]:
        calls, runnable, started = [], [], time.perf_counter()
        for index, messages in enumerate(messages_list):
            call = new_call(messages)
            text = self.render(messages)
            call.update(input_text=text, input_tokens=max(1, len(text) // 4))
            if call["input_tokens"] + max_tokens > self.args.max_model_len:
                call.update(status="context_overflow", error={"type": "ContextOverflow", "message": "fake overflow"})
            else:
                self.calls += 1
                output = self.responder(messages, self.calls)
                call.update(output_text=output, output_tokens=max(1, len(output) // 4), finish_reason="stop",
                            status="ok", engine_latency_seconds=None, latency_source="fake")
                if self.calls % 29 == 0:
                    call.update(status="truncated", finish_reason="length")
                runnable.append(index)
            calls.append(call)
        _amortize(calls, runnable, time.perf_counter() - started)
        return calls


def _amortize(calls: list[dict], runnable: list[int], wall: float) -> None:
    """llm_seconds = batch wall time / requests that reached the engine; never used as a latency."""
    for index in runnable:
        calls[index].update(llm_seconds=wall / len(runnable), batch_wall_seconds=wall, batch_requests=len(runnable))
    for call in calls:
        if call["llm_seconds"] is None:
            call["llm_seconds"] = 0.0


def _version(name: str) -> str | None:
    try:
        return importlib_metadata.version(name)
    except importlib_metadata.PackageNotFoundError:
        return None


# ---------------------------------------------------------------------------
# Sandboxed SQLite (2.2 run_sql, 3.1 - 3.5): read-only, table allow-list, time and row limits
# ---------------------------------------------------------------------------
SQL_ERROR_KINDS = ("compile_error", "policy_rejected", "timeout", "runtime_error")
_RESOURCE = re.compile(r"interrupted|too big|too large|too many|out of memory|overflow|depth", re.I)
_DENIED_FUNCTIONS = {"load_extension", "readfile", "writefile", "edit", "fts3_tokenizer"}


@dataclass
class SqlResult:
    """outcome: ok | no_rows | execution_error | bad_result_shape. rows/columns are the FULL result."""
    outcome: str
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    ids: list[str] = field(default_factory=list)
    error_kind: str | None = None
    error: str | None = None
    seconds: float = 0.0


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def create_flat_table(connection: sqlite3.Connection, evidence: list[dict], domain: Domain) -> None:
    """3.A flat table holding exactly this example's candidate records."""
    names = list(domain.column_types)
    connection.execute("CREATE TABLE evidence (" + ", ".join(
        f"{quote_ident(name)} {kind}" + (" PRIMARY KEY" if name == "evidence_id" else "")
        for name, kind in domain.column_types.items()) + ")")
    connection.executemany(f"INSERT INTO evidence VALUES ({', '.join('?' for _ in names)})",
                           [[row.get(name) for name in names] for row in evidence])


def execute_sql(connection: sqlite3.Connection, sql: str, *, allowed_tables: set[str], timeout: float,
                max_rows: int, need_evidence_id: bool) -> SqlResult:
    """Run ONE read-only statement. need_evidence_id: the result must have exactly one evidence_id column
    (other columns ignored) of non-null strings - that column is the prediction."""
    denied, timed_out = [], [False]
    allowed_lower = {name.lower() for name in allowed_tables}

    def authorizer(action, first, second, database, source):  # noqa: ARG001 - sqlite3 callback signature
        if action in (sqlite3.SQLITE_SELECT, getattr(sqlite3, "SQLITE_RECURSIVE", 33)):
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_READ and (database is None or (first or "").lower() in allowed_lower):
            return sqlite3.SQLITE_OK  # database None = a CTE's own rows (recursive CTEs), not a stored table
        if action == sqlite3.SQLITE_FUNCTION and (second or "").lower() not in _DENIED_FUNCTIONS:
            return sqlite3.SQLITE_OK
        denied.append((action, first, second))
        return sqlite3.SQLITE_DENY

    def progress():
        timed_out[0] = time.perf_counter() > deadline
        return int(timed_out[0])

    started = time.perf_counter()
    deadline = started + timeout
    connection.set_authorizer(authorizer)
    connection.set_progress_handler(progress, 1000)
    try:
        cursor = connection.execute(sql)  # execute(): one statement only
        columns = [item[0] for item in cursor.description or []]
        rows = cursor.fetchmany(max_rows + 1)
    except (sqlite3.Error, ValueError) as error:
        message = str(error)
        if timed_out[0]:
            kind, message = "timeout", f"Query exceeded {timeout:g} s"
        elif "one statement at a time" in message:
            kind = "compile_error"  # several statements: not one executable query
        elif denied or isinstance(error, sqlite3.ProgrammingError) or "not authorized" in message:
            kind = "policy_rejected"
        elif isinstance(error, sqlite3.OperationalError) and not _RESOURCE.search(message):
            kind = "compile_error"  # syntax, unknown table / column / function, misuse
        else:
            kind = "runtime_error"
        return SqlResult("execution_error", error_kind=kind, error=message[:500], seconds=time.perf_counter() - started)
    finally:
        connection.set_authorizer(None)
        connection.set_progress_handler(None, 0)
    seconds = time.perf_counter() - started
    if len(rows) > max_rows:
        return SqlResult("bad_result_shape", columns, error=f"Result exceeds {max_rows} rows", seconds=seconds)
    result = SqlResult("ok" if rows else "no_rows", columns, rows, seconds=seconds)
    if need_evidence_id:
        matches = [index for index, name in enumerate(columns) if name.lower() == "evidence_id"]
        if len(matches) != 1:
            return SqlResult("bad_result_shape", columns, error=f"Need exactly one evidence_id column; got {columns}",
                             seconds=seconds)
        result.ids = [row[matches[0]] for row in rows]
        if any(not isinstance(value, str) for value in result.ids):
            return SqlResult("bad_result_shape", columns, error="evidence_id values must be non-null strings",
                             seconds=seconds)
    return result


def lock_database(connection: sqlite3.Connection) -> None:
    connection.commit()
    connection.execute("PRAGMA query_only = ON")


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------
STATUSES = ("ok", "input_error", "context_overflow", "truncated", "generation_error", "unfinished_reasoning",
            "json_parse_error", "json_shape_error", "sql_output_error", "sql_execution_error", "sql_bad_result_shape",
            "agent_protocol_error", "agent_tool_budget_exceeded")


def joined_calls(calls: list[dict], key: str) -> str | None:
    texts = [call.get(key) for call in calls]
    if not calls or all(text is None for text in texts):
        return None
    if len(calls) == 1:
        return texts[0]
    return "\n".join(f"===== LLM call {position} of {len(calls)} =====\n{text if text is not None else ''}"
                     for position, text in enumerate(texts, start=1))


def make_result(ctx: "RunContext", example: dict, condition: str, *, status: str, error: dict | None,
                predicted: list[str], calls: list[dict], tool_seconds: float, artifacts: dict | None = None,
                sql: dict | None = None, model_label: str | None = None) -> dict:
    """One scored record. sql: per-item SQL counters {calls, output_errors, execution_errors, error_kinds{},
    bad_shape, no_rows} (None for methods without SQL)."""
    require(status in STATUSES, f"Unknown status {status}")
    ok = status == "ok"
    metrics = None if status == "input_error" else score_predictions(predicted, example, ok)
    reached = [call for call in calls if call.get("status") not in (None, "context_overflow")
               and call.get("output_tokens") is not None]
    input_tokens = sum(call.get("input_tokens") or 0 for call in calls)
    output_tokens = sum(call.get("output_tokens") or 0 for call in calls)
    llm_seconds = sum(call.get("llm_seconds") or 0.0 for call in calls)
    latencies = [call.get("engine_latency_seconds") for call in reached]
    latency = sum(latencies) if reached and all(value is not None for value in latencies) else None
    llm_input, llm_output = joined_calls(calls, "input_text"), joined_calls(calls, "output_text")
    return {
        "result_key": f"{example['example_id']}::{condition}", "example_id": example["example_id"],
        "base_id": example.get("base_id"), "domain": example.get("domain"), "difficulty": example.get("difficulty"),
        "template_id": example.get("template_id"), "context_size": example.get("context_size"),
        "gold_count": example.get("gold_count"), "tier": ctx.method.tier, "method": ctx.method.name,
        "condition": condition, "model": model_label or ctx.args.model,
        "revision": None if model_label else ctx.resolved_revision,
        "temperature": ctx.args.temperature, "seed": ctx.args.seed, "status": status, "error": error,
        "predicted_evidence_ids": list(dict.fromkeys(predicted)) if ok else [],
        "golden_evidence_ids": list(example.get("golden_evidence_ids") or []), "metrics": metrics,
        "input_tokens": input_tokens if calls else 0, "output_tokens": output_tokens if calls else 0,
        "llm_calls": len(calls), "time_seconds": llm_seconds + tool_seconds, "llm_seconds": llm_seconds,
        "tool_seconds": tool_seconds, "llm_latency_seconds": latency,
        "llm_input_full": llm_input, "llm_output_full": llm_output,
        "llm_input_chars": len(llm_input or ""), "llm_output_chars": len(llm_output or ""),
        "call_log": [{key: call.get(key) for key in ("status", "input_tokens", "output_tokens", "finish_reason",
                                                      "engine_latency_seconds", "latency_source", "llm_seconds",
                                                      "batch_wall_seconds", "batch_requests", "error")} for call in calls],
        "sql": sql, "artifacts": artifacts or {},
    }


def input_error_result(ctx: "RunContext", example: dict, condition: str, error: Exception) -> dict:
    return make_result(ctx, example, condition, status="input_error", predicted=[], calls=[], tool_seconds=0.0,
                       error={"stage": "input_validation", "type": type(error).__name__, "message": str(error)[:500]})


def call_failure(call: dict, stage: str) -> tuple[str, dict]:
    """Status and error of an LLM call that did not finish normally."""
    error = call.get("error") or {"type": call["status"], "message": f"finish_reason={call.get('finish_reason')}"}
    return call["status"], dict(error, stage=stage)


def new_sql_counters() -> dict:
    return {"calls": 0, "output_errors": 0, "execution_errors": 0, "error_kinds": {kind: 0 for kind in SQL_ERROR_KINDS},
            "bad_shape": 0, "no_rows": 0, "rows": 0}


def count_sql(counters: dict, result: SqlResult) -> None:
    counters["calls"] += 1
    if result.outcome == "execution_error":
        counters["execution_errors"] += 1
        counters["error_kinds"][result.error_kind] = counters["error_kinds"].get(result.error_kind, 0) + 1
    elif result.outcome == "bad_result_shape":
        counters["bad_shape"] += 1
    elif result.outcome == "no_rows":
        counters["no_rows"] += 1
    else:
        counters["rows"] += 1


# ---------------------------------------------------------------------------
# Summaries
# ---------------------------------------------------------------------------
METRIC_FIELDS = {"accuracy": "exact_match", "precision": "precision", "recall": "recall", "f1": "f1"}


def _mean(values: list[float]) -> float | None:
    return statistics.fmean(values) if values else None


def _p95(values: list[float]) -> float | None:
    return sorted(values)[math.ceil(0.95 * len(values)) - 1] if values else None


def bootstrap_ci(rows: list[dict], level: float, samples: int, seed: int) -> dict[str, tuple]:
    """Percentile cluster bootstrap over base_id (context variants of one base question are correlated)."""
    empty = {name: (None, None) for name in METRIC_FIELDS}
    if not rows or samples < 1:
        return empty
    clusters: dict[Any, list[float]] = {}
    for row in rows:
        entry = clusters.setdefault(row.get("base_id") or row["example_id"], [0.0] * (len(METRIC_FIELDS) + 1))
        for position, name in enumerate(METRIC_FIELDS.values()):
            entry[position] += float(row["metrics"][name])
        entry[-1] += 1.0
    table, alpha = list(clusters.values()), (1.0 - level) / 2.0
    rng = random.Random(seed)
    columns: list[list[float]] = [[] for _ in METRIC_FIELDS]
    for _ in range(samples):
        drawn = [table[rng.randrange(len(table))] for _ in table]
        count = sum(entry[-1] for entry in drawn)
        for position in range(len(METRIC_FIELDS)):
            columns[position].append(sum(entry[position] for entry in drawn) / count)

    def quantile(values: list[float], q: float) -> float:
        values = sorted(values)
        position = q * (len(values) - 1)
        low, high = math.floor(position), math.ceil(position)
        return values[low] + (values[high] - values[low]) * (position - low)
    return {name: (quantile(column, alpha), quantile(column, 1 - alpha)) for name, column in zip(METRIC_FIELDS, columns)}


def aggregate(rows: list[dict], args: argparse.Namespace) -> dict:
    """One summary row. Denominators: item rates over scored items (input errors excluded);
    *_share over all predicted IDs; SQL rates per SQL statement run (sql_rate_basis)."""
    scored = [row for row in rows if row["metrics"] is not None]
    n = len(scored)

    def rate(count: int, denominator: int | None = None) -> float | None:
        denominator = n if denominator is None else denominator
        return count / denominator if denominator else None

    def status_rate(*statuses: str) -> float | None:
        return rate(sum(row["status"] in statuses for row in scored))
    out: dict[str, Any] = {"results": len(rows), "scored": n, "input_errors": len(rows) - n,
                           "correct": sum(row["metrics"]["exact_match"] for row in scored)}
    for name, key in METRIC_FIELDS.items():
        out[name] = _mean([float(row["metrics"][key]) for row in scored])
    intervals = bootstrap_ci(scored, args.confidence_level, args.bootstrap_samples, args.seed)
    for name in METRIC_FIELDS:
        out[f"{name}_ci_lower"], out[f"{name}_ci_upper"] = intervals[name]
    # time, tokens, full LLM input/output
    seconds = [row["time_seconds"] for row in scored]
    latencies = [row["llm_latency_seconds"] for row in scored if row["llm_latency_seconds"] is not None]
    out.update({
        "time_seconds_total": sum(seconds), "time_seconds_mean": _mean(seconds), "time_seconds_p95": _p95(seconds),
        "llm_seconds_total": sum(row["llm_seconds"] for row in scored),
        "tool_seconds_total": sum(row["tool_seconds"] for row in scored),
        "llm_latency_seconds_mean": _mean(latencies), "llm_latency_seconds_p95": _p95(latencies),
        "llm_latency_available": len(latencies),
        "input_tokens_total": sum(row["input_tokens"] for row in scored),
        "input_tokens_mean": _mean([row["input_tokens"] for row in scored]),
        "output_tokens_total": sum(row["output_tokens"] for row in scored),
        "output_tokens_mean": _mean([row["output_tokens"] for row in scored]),
        "llm_calls_total": sum(row["llm_calls"] for row in scored),
        "llm_calls_mean": _mean([row["llm_calls"] for row in scored]),
        "llm_input_chars_total": sum(row["llm_input_chars"] for row in scored),
        "llm_input_chars_mean": _mean([row["llm_input_chars"] for row in scored]),
        "llm_output_chars_total": sum(row["llm_output_chars"] for row in scored),
        "llm_output_chars_mean": _mean([row["llm_output_chars"] for row in scored]),
    })
    # distractor categories: item rate (prediction includes >= 1 such record) and share of predicted IDs
    predicted_total = sum(row["metrics"]["predicted_count"] for row in scored)
    out["gold_share"] = rate(sum(row["metrics"]["hits"] for row in scored), predicted_total)
    for name in [*CATEGORIES, "invalid"]:
        out[f"{name}_rate"] = rate(sum(row["metrics"]["category_counts"].get(name, 0) > 0 for row in scored))
        out[f"{name}_share"] = rate(sum(row["metrics"]["category_counts"].get(name, 0) for row in scored), predicted_total)
    with_cutoff = [row for row in scored if row["metrics"].get("post_cutoff_count") is not None]
    out["post_cutoff_rate"] = (sum(row["metrics"]["post_cutoff_count"] > 0 for row in with_cutoff) / len(with_cutoff)
                               if with_cutoff else None)
    out["post_cutoff_share"] = (rate(sum(row["metrics"]["post_cutoff_count"] for row in with_cutoff), predicted_total)
                                if with_cutoff else None)
    out["any_distractor_rate"] = rate(sum(bool(row["metrics"]["extra_ids"]) for row in scored))
    out["empty_prediction_rate"] = rate(sum(row["metrics"]["predicted_count"] == 0 for row in scored))
    # failure modes (item level)
    out.update({
        "ok_rate": status_rate("ok"),
        "json_parse_error_rate": status_rate("json_parse_error"),
        "json_shape_error_rate": status_rate("json_shape_error"),
        "context_overflow_rate": status_rate("context_overflow"),
        "truncated_rate": status_rate("truncated"),
        "unfinished_reasoning_rate": status_rate("unfinished_reasoning"),
        "generation_error_rate": status_rate("generation_error"),
    })
    # SQL (per statement run; Tier 3 runs one per item, the 2.2 agent may run up to the tool budget)
    sql_rows = [row["sql"] for row in scored if row.get("sql")]
    if sql_rows:
        calls = sum(item["calls"] for item in sql_rows)
        out.update({"sql_rate_basis": "per_sql_statement_run", "sql_statements": calls,
                    "sql_output_error_rate": status_rate("sql_output_error"),
                    "sql_execution_error_rate": rate(sum(item["execution_errors"] for item in sql_rows), calls),
                    "sql_bad_result_shape_rate": rate(sum(item["bad_shape"] for item in sql_rows), calls),
                    "sql_no_record_rate": rate(sum(item["no_rows"] for item in sql_rows), calls)})
        for kind in SQL_ERROR_KINDS:
            out[f"sql_{kind}_rate"] = rate(sum(item["error_kinds"].get(kind, 0) for item in sql_rows), calls)
    agent = [row["artifacts"]["agent"] for row in scored if (row.get("artifacts") or {}).get("agent")]
    if agent:
        out.update({"agent_protocol_error_rate": status_rate("agent_protocol_error"),
                    "agent_tool_budget_exceeded_rate": status_rate("agent_tool_budget_exceeded"),
                    "agent_tool_calls_mean": _mean([item["tool_calls"] for item in agent]),
                    "agent_unseen_id_rate": rate(sum(item["unseen_ids"] > 0 for item in agent))})
    pools = [row["artifacts"]["rag"] for row in scored if (row.get("artifacts") or {}).get("rag")]
    if pools:
        out.update({"rag_pool_gold_recall_mean": _mean([item["pool_gold_recall"] for item in pools]),
                    "rag_pool_complete_rate": rate(sum(item["pool_gold_recall"] == 1.0 for item in pools))})
    out["status_counts"] = {status: sum(row["status"] == status for row in rows) for status in STATUSES
                            if any(row["status"] == status for row in rows)}
    return out


SUMMARY_IDENTITY = ("tier", "method", "condition", "domain", "model", "revision", "temperature", "seed",
                    "group_by", "group_value")


def summarize(results: list[dict], conditions: tuple[str, ...], args: argparse.Namespace) -> list[dict]:
    groups = {"overall": lambda row: "all", "difficulty": lambda row: row["difficulty"],
              "context_size": lambda row: row["context_size"],
              "difficulty_x_context_size": lambda row: f"L{row['difficulty']}_n{row['context_size']}"}
    table = []
    for condition in conditions:
        mine = [row for row in results if row["condition"] == condition]
        for group_by, key in groups.items():
            for value in sorted({key(row) for row in mine}, key=lambda value: (str(type(value)), value)):
                rows = [row for row in mine if key(row) == value]
                identity = {"tier": rows[0]["tier"], "method": rows[0]["method"], "condition": condition,
                            "domain": "+".join(sorted({str(row["domain"]) for row in rows})), "model": rows[0]["model"],
                            "revision": rows[0]["revision"], "temperature": rows[0]["temperature"],
                            "seed": rows[0]["seed"], "group_by": group_by, "group_value": value}
                table.append({**identity, **aggregate(rows, args)})
    return table


RESULT_COLUMNS = ["result_key", "example_id", "base_id", "domain", "difficulty", "template_id", "context_size",
                  "gold_count", "tier", "method", "condition", "model", "revision", "temperature", "seed", "status",
                  "error_stage", "error_type", "error_message", "exact_match", "precision", "recall", "f1",
                  "predicted_count", "hits", *(f"{name}_count" for name in [*CATEGORIES, "invalid"]), "post_cutoff_count",
                  "predicted_evidence_ids", "golden_evidence_ids", "missed_ids", "extra_ids",
                  "time_seconds", "llm_seconds", "tool_seconds", "llm_latency_seconds", "engine_latency_seconds",
                  "input_tokens", "output_tokens", "llm_calls", "sql_statements", "sql_execution_errors",
                  "sql_no_rows", "sql", "retrieval_scores", "llm_input_chars", "llm_output_chars", "llm_input_full", "llm_output_full"]


def flat_result(row: dict) -> dict:
    metrics, error, sql = row["metrics"] or {}, row["error"] or {}, row.get("sql") or {}
    counts = metrics.get("category_counts") or {}
    statements = (row.get("artifacts") or {}).get("sql_statements")
    flat = {key: row.get(key) for key in RESULT_COLUMNS if key in row}
    flat.update({"error_stage": error.get("stage"), "error_type": error.get("type"), "error_message": error.get("message"),
                 "exact_match": metrics.get("exact_match"), "precision": metrics.get("precision"),
                 "recall": metrics.get("recall"), "f1": metrics.get("f1"),
                 "predicted_count": metrics.get("predicted_count"), "hits": metrics.get("hits"),
                 "post_cutoff_count": metrics.get("post_cutoff_count"),
                 "missed_ids": metrics.get("missed_ids"), "extra_ids": metrics.get("extra_ids"),
                 "engine_latency_seconds": row.get("llm_latency_seconds"),  # alias read by run_benchmark_matrix.py
                 "sql_statements": sql.get("calls"), "sql_execution_errors": sql.get("execution_errors"),
                 "sql_no_rows": sql.get("no_rows"),
                 "sql": "\n;\n".join(statements) if statements else None,
                 "retrieval_scores": (row.get("artifacts") or {}).get("ranking")})
    for name in [*CATEGORIES, "invalid"]:
        flat[f"{name}_count"] = counts.get(name) if metrics else None
    return flat


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    csv.field_size_limit(sys.maxsize)
    temporary = path.with_name("." + path.name + ".partial")
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value, ensure_ascii=False) if isinstance(value, (list, dict)) else value
                             for key, value in row.items()})
    os.replace(temporary, path)


def write_json(path: Path, value: Any) -> None:
    temporary = path.with_name("." + path.name + ".partial")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(temporary, path)


# ---------------------------------------------------------------------------
# Method plumbing and the run loop
# ---------------------------------------------------------------------------
@dataclass
class Method:
    tier: str                       # e.g. "tier1_data_in_prompt"
    name: str                       # results/<input>/<name>/...
    conditions: tuple[str, ...]
    prompts: dict                   # everything prompt-like, fingerprinted for --resume
    process: Callable[["RunContext", list[tuple[dict, str]]], list[dict]]
    responder: Callable[[list[dict], int], str]
    script: Path
    add_arguments: Callable[[argparse.ArgumentParser], None] = lambda parser: None
    uses_llm: bool = True           # False: no vLLM, no prompts (Tier 1 reference rankers)
    run_leaf: Callable[[argparse.Namespace], str] | None = None  # run-folder name; default <model>_t<T>_s<seed>


@dataclass
class RunContext:
    args: argparse.Namespace
    method: Method
    state: dict = field(default_factory=dict)
    _backend: Any = None

    @property
    def backend(self):
        if self._backend is None:
            self._backend = (FakeBackend(self.args, self.method.responder) if self.args.backend == "fake"
                             else VLLMBackend(self.args))
            LOG.info("Backend ready: %s", {key: value for key, value in self._backend.info.items() if key != "engine_kwargs"})
        return self._backend

    @property
    def resolved_revision(self) -> str | None:
        if self._backend is not None:
            return self._backend.info.get("resolved_revision")
        return self.state.get("resolved_revision", self.args.revision)

    def generate(self, messages_list: list[list[dict]], max_tokens: int | None = None) -> list[dict]:
        if not messages_list:
            return []
        return self.backend.generate(messages_list, max_tokens or self.args.max_tokens)


def resolve_model_name(name: str) -> str:
    name = name.strip()
    folded = {label.casefold(): model for label, model in MODEL_NAMES.items()}
    return MODEL_NAMES.get(name) or folded.get(name.casefold(), name)


def add_common_arguments(parser: argparse.ArgumentParser, methods: Method | list[Method]) -> None:
    methods = methods if isinstance(methods, list) else [methods]
    choices = [condition for method in methods for condition in method.conditions]
    parser.add_argument("--input", type=Path, help="broker.parquet or edgar.parquet (also .jsonl / .json)")
    parser.add_argument("--conditions", nargs="+", choices=choices,
                        help="Subset of conditions to run (default: every condition of the selected method)")
    parser.add_argument("--run-dir", type=Path, help="Default: artifacts/results/<input stem>/<tier>/<model>_t<T>_s<seed>...")
    resume = parser.add_mutually_exclusive_group()
    resume.add_argument("--resume", action="store_true", help="Continue the run in --run-dir; configuration must match")
    resume.add_argument("--auto-resume", action="store_true",
                        help="Resume if the run folder already holds a run, else start one (for long batch scripts)")
    resume.add_argument("--overwrite", action="store_true",
                        help="Delete this run folder's previous results first (re-runnable smoke tests)")
    parser.add_argument("--per-level", type=int, help="Balanced sample: N distinct base questions per difficulty")
    parser.add_argument("--smoke-test", action="store_true", help="Shortcut for --per-level 4")
    parser.add_argument("--difficulties", type=int, nargs="+", help="Only these difficulty levels (1 2 3)")
    parser.add_argument("--context-sizes", type=int, nargs="+", help="Only these context sizes (10 50 100 500 1000)")
    parser.add_argument("--example-ids", nargs="+", help="Only these example_id values")
    parser.add_argument("--limit", type=int, help="Keep the first N selected examples (debugging)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Generation seed (and random previews in 2.2)")
    parser.add_argument("--split-seed", type=int, default=DEFAULT_SEED, help="Example-selection seed for --per-level")
    parser.add_argument("--backend", choices=["vllm", "fake"], default="vllm", help="'fake' = CPU harness check, meaningless scores")
    parser.add_argument("--model", default=DEFAULT_MODEL, help="Label (" + "; ".join(MODEL_NAMES) + "), HF ID or local dir")
    parser.add_argument("--revision", help="HF revision (pinned SHA for the default model, else main resolved at load)")
    parser.add_argument("--dtype", default="bfloat16")
    parser.add_argument("--tensor-parallel-size", type=int, default=1)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.85)
    parser.add_argument("--max-model-len", type=int, default=16384,
                        help="Prompt + output token limit; longer prompts are recorded as context_overflow, never truncated")
    parser.add_argument("--max-num-seqs", type=int, default=DEFAULT_BATCH_SIZE, help="Concurrent sequences in the engine")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="(example, condition) tasks per batch (default 256)")
    parser.add_argument("--max-tokens", type=int, default=2048, help="Output budget of every LLM call")
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--thinking", action="store_true", help="Qwen3/Qwen3.5 thinking mode (</think> is parsed)")
    parser.add_argument("--enforce-eager", action="store_true")
    parser.add_argument("--prefix-caching", action="store_true", help="vLLM prefix caching (off by default for comparable timing)")
    parser.add_argument("--confidence-level", type=float, default=0.95)
    parser.add_argument("--bootstrap-samples", type=int, default=1000, help="Cluster bootstrap over base_id; 0 disables CIs")
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument("--self-test", action="store_true", help="CPU checks with the fake backend (no GPU)")
    parser.add_argument("--show-hidden-fields", action="store_true",
                        help="Show fields the benchmark marks visible=false (EDGAR concept) - reproduces the worked examples; "
                             "breaks the v7 retriever contract")
    parser.add_argument("--no-value-vocabulary", action="store_true",
                        help="Do not list the EDGAR item codes in schema descriptions (2.2, Tier 3)")
    for method in methods:
        method.add_arguments(parser)


def validate_common_arguments(parser: argparse.ArgumentParser, args: argparse.Namespace, method: Method) -> None:
    if args.conditions is None:
        args.conditions = list(method.conditions)
    wrong = [condition for condition in args.conditions if condition not in method.conditions]
    if wrong:
        parser.error(f"--conditions {wrong} do not belong to {method.name} (conditions: {', '.join(method.conditions)})")
    if not args.self_test and args.input is None:
        parser.error("--input is required")
    args.model = resolve_model_name(args.model)
    if args.revision is None:
        args.revision = PINNED_REVISIONS.get(args.model, "main")
    model_name = Path(args.model).name if Path(args.model).is_dir() else args.model
    if args.thinking and not re.search(r"(?i)(^|/)(qwen3|gemma-?4)", model_name):
        parser.error("--thinking is only supported for Qwen3/Qwen3.5 and Gemma 4")
    if args.smoke_test:
        if args.per_level not in (None, 4):
            parser.error("--smoke-test conflicts with --per-level")
        args.per_level = 4
    for name in ("tensor_parallel_size", "max_model_len", "max_num_seqs", "batch_size", "max_tokens"):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    if args.per_level is not None and args.per_level < 1:
        parser.error("--per-level must be positive")
    if not 0 < args.gpu_memory_utilization < 1:
        parser.error("--gpu-memory-utilization must be between 0 and 1")
    if not math.isfinite(args.temperature) or args.temperature < 0:
        parser.error("--temperature must be finite and nonnegative")
    if not 0 < args.confidence_level < 1 or args.bootstrap_samples < 0:
        parser.error("--confidence-level must be in (0, 1) and --bootstrap-samples nonnegative")
    args.conditions = [condition for condition in dict.fromkeys(args.conditions)]


def setup_logging(level: str, path: Path | None = None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if path is not None:
        handlers.append(logging.FileHandler(path, encoding="utf-8"))
    logging.basicConfig(level=getattr(logging, level.upper(), logging.INFO), handlers=handlers, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def model_slug(model: str) -> str:
    name = Path(model).name if Path(model).is_dir() else model.replace("/", "__")
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name) or "model"


FINGERPRINT_EXCLUDED = {"input", "run_dir", "resume", "auto_resume", "overwrite", "log_level", "self_test", "smoke_test",
                        "batch_size", "confidence_level", "bootstrap_samples"}
RUN_FILES = ("results.jsonl", "results.csv", "summary.csv", "summary.json", "run_config.json", "run_metadata.json", "run.log")


def run_benchmark(method: Method, args: argparse.Namespace) -> int:
    input_path = Path(os.path.abspath(args.input))  # keep symlink names: run folder and metadata sidecar follow --input
    leaf = (method.run_leaf(args) if method.run_leaf else f"{model_slug(args.model)}_t{args.temperature:g}_s{args.seed}")
    leaf += (f"_perlevel{args.per_level}" if args.per_level else "") + ("_fake" if args.backend == "fake" else "")
    run_dir = Path(args.run_dir or ARTIFACTS_DIR / "results" / input_path.stem / method.name / leaf).resolve()
    if getattr(args, "overwrite", False):
        for name in RUN_FILES:  # only this harness's own files; anything else in the folder is left alone
            (run_dir / name).unlink(missing_ok=True)
    if getattr(args, "auto_resume", False):
        args.resume = (run_dir / "run_config.json").is_file()
        if args.resume and not any((run_dir / "results.jsonl").read_text(encoding="utf-8").strip()
                                   if (run_dir / "results.jsonl").is_file() else ""):
            LOG.warning("%s holds a run with no results; starting it fresh", run_dir)
            for name in RUN_FILES:
                (run_dir / name).unlink(missing_ok=True)
            args.resume = False
    run_dir.mkdir(parents=True, exist_ok=True)
    setup_logging(args.log_level, run_dir / "run.log")
    session_started = time.monotonic()
    all_examples = load_examples(input_path)
    domains = configure_domains(all_examples, input_path, args)  # vocabulary from the whole file, not the selection
    examples, policy = select_examples(all_examples, args)
    conditions = tuple(condition for condition in method.conditions if condition in args.conditions)
    config = {key: (str(value) if isinstance(value, Path) else value) for key, value in sorted(vars(args).items())
              if key not in FINGERPRINT_EXCLUDED}
    fingerprint = stable_hash({"input_sha256": file_sha256(input_path), "config": config, "prompts": method.prompts,
                               "domains": domains,
                               "scripts": {path.name: file_sha256(path) for path in (method.script, Path(__file__))},
                               "examples": [example["example_id"] for example in examples]})
    results_path, config_path = run_dir / "results.jsonl", run_dir / "run_config.json"
    done: dict[str, dict] = {}
    if args.resume:
        require(config_path.is_file(), f"--resume needs an existing run in {run_dir}")
        previous = json.loads(config_path.read_text(encoding="utf-8"))
        require(previous.get("fingerprint") == fingerprint,
                "Resume rejected: input, examples, scripts, prompts or configuration changed; use a new --run-dir")
        if results_path.is_file():
            with results_path.open("rb+") as handle:  # drop a torn final line, keep everything else
                content = handle.read()
                if content and not content.endswith(b"\n"):
                    handle.truncate(content.rfind(b"\n") + 1)
            with results_path.open(encoding="utf-8") as handle:
                for line in handle:
                    row = json.loads(line)
                    done[row["result_key"]] = row
    else:
        require(not results_path.exists(), f"{results_path} exists; pass --resume or choose another --run-dir")
        write_json(config_path, {"created_at": utc_now(), "fingerprint": fingerprint, "tier": method.tier,
                                 "method": method.name, "conditions": list(conditions), "input": str(input_path),
                                 "selection_policy": policy, "selected_examples": len(examples), "config": config,
                                 "domains": domains,
                                 "prompts": method.prompts})
    tasks = [(example, condition) for example in examples for condition in conditions]
    pending = [task for task in tasks if f"{task[0]['example_id']}::{task[1]}" not in done]
    LOG.info("%s on %s: %d examples x %d conditions = %d tasks, %d pending, batch size %d; run dir %s", method.name,
             input_path.name, len(examples), len(conditions), len(tasks), len(pending), args.batch_size, run_dir)
    ctx = RunContext(args=args, method=method)
    metadata = {"status": "running", "tier": method.tier, "method": method.name, "run_dir": str(run_dir),
                "started_at": utc_now(), "python": sys.version, "platform": platform.platform()}
    write_json(run_dir / "run_metadata.json", metadata)

    def on_sigterm(signum, frame):  # noqa: ARG001
        raise Interrupted(f"signal {signum}")
    previous_handler = signal.signal(signal.SIGTERM, on_sigterm)
    code = EXIT_OK
    try:
        with results_path.open("a", encoding="utf-8") as sink:
            for start in range(0, len(pending), args.batch_size):
                batch = pending[start:start + args.batch_size]
                batch_started = time.perf_counter()
                for row in method.process(ctx, batch):
                    sink.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
                    done[row["result_key"]] = row
                sink.flush()
                os.fsync(sink.fileno())
                LOG.info("Results %d/%d (batch of %d in %.1f s)", sum(f"{e['example_id']}::{c}" in done for e, c in tasks),
                         len(tasks), len(batch), time.perf_counter() - batch_started)
        metadata["status"] = "complete"
    except (KeyboardInterrupt, Interrupted) as error:
        LOG.warning("Interrupted (%s); rerun the same command with --resume", error)
        metadata["status"], code = "interrupted", EXIT_INTERRUPTED
    except Exception:  # noqa: BLE001 - export partial results, then fail
        LOG.exception("Run failed; partial results exported. Fix the cause, then --resume")
        metadata["status"], code = "failed", EXIT_ERROR
    finally:
        signal.signal(signal.SIGTERM, previous_handler)
        order = {f"{example['example_id']}::{condition}": position for position, (example, condition) in enumerate(tasks)}
        results = sorted((row for key, row in done.items() if key in order), key=lambda row: order[row["result_key"]])
        table = summarize(results, conditions, args)
        write_csv(run_dir / "results.csv", RESULT_COLUMNS, [flat_result(row) for row in results])
        summary_columns = list(SUMMARY_IDENTITY) + [key for key in (table[0] if table else {}) if key not in SUMMARY_IDENTITY]
        write_csv(run_dir / "summary.csv", summary_columns, table)
        write_json(run_dir / "summary.json", {"tier": method.tier, "method": method.name, "conditions": list(conditions),
                                              "completed_results": len(results), "expected_results": len(tasks),
                                              "status": metadata["status"], "table": table,
                                              "notes": SUMMARY_NOTES})
        backend_info = ctx._backend.info if ctx._backend is not None else None
        metadata.update(finished_at=utc_now(), completed_results=len(results), expected_results=len(tasks),
                        session_wall_seconds=time.monotonic() - session_started, backend=backend_info)
        write_json(run_dir / "run_metadata.json", metadata)
        for row in table:
            if row["group_by"] in ("overall", "difficulty"):
                LOG.info("%-16s %-12s %-6s acc=%s f1=%s n=%d in_tok=%d out_tok=%d time=%.1fs", row["condition"],
                         row["group_by"], row["group_value"], _fmt(row["accuracy"]), _fmt(row["f1"]), row["scored"],
                         row["input_tokens_total"], row["output_tokens_total"], row["time_seconds_total"])
    return code


SUMMARY_NOTES = [
    "accuracy = exact set match; precision/recall/f1 are per-item then averaged over scored items; failures score 0.",
    "<category>_rate = share of scored items whose prediction contains >= 1 record of that category; "
    "<category>_share = share of all predicted IDs. forward_looking = the dataset's look_ahead distractors; "
    "same_broker_item = same_broker (broker) or same_item (EDGAR); invalid = IDs not in the context.",
    "post_cutoff_rate / _share: predictions dated after the question's as-of cutoff (v7 diagnostics.post_cutoff_ids), "
    "in ANY category. In v7, forward_looking (look_ahead) covers only later versions of a requested series; other "
    "future rows keep their identity category, so post_cutoff_rate is the complete forward-looking measure.",
    "time_seconds = llm_seconds (generation batch wall time / requests in the batch) + tool_seconds (local work). "
    "llm_latency_seconds = vLLM per-request engine latency when reported, else null (never estimated).",
    "SQL rates are per SQL statement run (Tier 3: one per item; 2.2: every run_sql call). sql_output_error_rate is "
    "per item (the model's output was not a SELECT/WITH statement).",
    "Full LLM input/output per item are in results.csv / results.jsonl (llm_input_full, llm_output_full); the "
    "summary reports their total and mean character counts.",
    "R.1 - R.4 (Tier 1 reference rankers) use no LLM: tokens are 0, time_seconds is the item's own ranking wall "
    "time (embedding encode + scoring), and results.csv retrieval_scores holds {evidence_id: score} for every record.",
]


def _fmt(value) -> str:
    return "n/a" if value is None else f"{value:.3f}"


def main_for(method: Method, self_test: Callable[[argparse.Namespace], int], doc: str, *,
             alternatives: tuple[Method, ...] = (), choose: Callable[[argparse.Namespace], Method] | None = None) -> None:
    """Parse, validate and run. A script hosting several methods passes alternatives and choose(args) -> Method."""
    parser = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_arguments(parser, [method, *alternatives])
    args = parser.parse_args()
    if choose is not None:
        try:
            method = choose(args)
        except FinpitError as error:
            parser.error(str(error))
    validate_common_arguments(parser, args, method)
    setup_logging(args.log_level)
    try:
        code = self_test(args) if args.self_test else run_benchmark(method, args)
    except FinpitError as error:
        LOG.error("%s", error)
        code = EXIT_ERROR
    except KeyboardInterrupt:
        code = EXIT_INTERRUPTED
    sys.exit(code)


# ---------------------------------------------------------------------------
# Self-test support: a tiny synthetic benchmark for both domains
# ---------------------------------------------------------------------------
def synthetic_examples() -> list[dict]:
    examples = []
    for domain in ("broker", "edgar"):
        for level in (1, 2, 3):
            for size in (6, 12):
                rows = []
                for index in range(size):
                    day = f"2021-{1 + index % 12:02d}-{10 + level:02d}"
                    if domain == "broker":
                        content = {"date": day, "firm": f"Firm{index % 3}", "ticker": ["AAA", "BBB"][index % 2],
                                   "priorPriceTarget": 90.0 + index, "currentPriceTarget": 100.0 + index}
                    else:
                        content = {"entity_name": "Test Co", "ticker": "TST", "cik": "0000000001",
                                   "item": ["revenue", "net_income"][index % 2],
                                   "concept": ["Revenues", "NetIncomeLoss"][index % 2], "taxonomy": "us-gaap",
                                   "unit": "USD", "start": "2020-01-01", "end": "2020-12-31", "form": "10-K",
                                   "accn": f"0000000001-21-{index:06d}", "filed": day, "val": 1000 + index}
                    rows.append({"evidence_id": "e_" + stable_hash([domain, level, size, content])[:12], **content})
                gold_count = {1: 1, 2: 2, 3: 4}[level]
                ids = [row["evidence_id"] for row in rows]
                distractors = ids[gold_count:]
                example = {"example_id": f"b_{domain}{level}_{size}", "base_id": f"b_{domain}{level}", "domain": domain,
                           "difficulty": level, "template_id": f"L{level}_synthetic", "context_size": size,
                           "gold_count": gold_count,
                           "question": ("Rules: synthetic. Return only the IDs of the records needed to answer; "
                                        f"{PREAMBLE_MARKER}Which records? Return the IDs of the {gold_count} records needed."),
                           "evidence_list": rows, "golden_evidence_ids": ids[:gold_count], "distractor_ids": distractors}
                cats = ["stale_distractor_ids", "look_ahead_distractor_ids", "same_company_distractor_ids",
                        "same_broker_distractor_ids" if domain == "broker" else "same_item_distractor_ids",
                        "random_distractor_ids"]
                for name in LIST_COLUMNS:
                    example.setdefault(name, [])
                for position, identifier in enumerate(distractors):
                    example[cats[position % len(cats)]].append(identifier)
                examples.append(example)
    examples[-1]["evidence_list"][0].pop("ticker")  # one invalid example exercises input_error
    return examples


def self_test_harness(method: Method, args: argparse.Namespace, directory: Path) -> None:
    """Fake-backend end-to-end run, resume of a finished run, and a rejected configuration change."""
    require(parse_id_list('["a", "b"]') == ["a", "b"], "parse_id_list changed")
    require(final_answer_text("x</think>\n```json\n[]\n```", True) == ("[]", True), "final_answer_text changed")
    for bad, kind in (('["a"', "json_parse_error"), ('{"a": 1}', "json_shape_error")):
        try:
            parse_id_list(bad)
        except OutputError as error:
            require(error.kind == kind, f"{bad!r} gave {error.kind}")
        else:
            raise FinpitError(f"{bad!r} was accepted")
    path = directory / "synthetic.jsonl"
    path.write_text("".join(json.dumps(example) + "\n" for example in synthetic_examples()), encoding="utf-8")
    test_args = argparse.Namespace(**vars(args))
    test_args.__dict__.update(input=path, run_dir=directory / method.name, backend="fake", resume=False,
                              per_level=None, batch_size=5, max_model_len=args.max_model_len, bootstrap_samples=50,
                              conditions=list(method.conditions), auto_resume=False, overwrite=False)
    require(run_benchmark(method, test_args) == EXIT_OK, "Fake run failed")
    rows = [json.loads(line) for line in (test_args.run_dir / "results.jsonl").read_text().splitlines()]
    require(len(rows) == 12 * len(test_args.conditions), f"Expected {12 * len(test_args.conditions)} results, got {len(rows)}")
    require(sum(row["status"] == "input_error" for row in rows) == len(test_args.conditions), "input_error not exercised")
    require(any(row["status"] == "ok" for row in rows), "No successful result")
    with (test_args.run_dir / "summary.csv").open(encoding="utf-8") as handle:
        summary = list(csv.DictReader(handle))
    for column in ("accuracy", "precision", "recall", "f1", "time_seconds_total", "input_tokens_total",
                   "output_tokens_total", "llm_input_chars_total", "stale_rate", "forward_looking_rate",
                   "same_company_rate", "same_broker_item_rate", "random_rate", "json_parse_error_rate"):
        require(column in summary[0], f"summary.csv lacks {column}")
    with (test_args.run_dir / "results.csv").open(encoding="utf-8") as handle:
        flat = list(csv.DictReader(handle))
    require(all(row["llm_input_full"] for row in flat if row["llm_calls"] not in ("", "0")), "Full LLM input missing")
    test_args.resume = True
    require(run_benchmark(method, test_args) == EXIT_OK, "Resume of a finished run failed")
    require(len((test_args.run_dir / "results.jsonl").read_text().splitlines()) == len(rows), "Resume duplicated results")
    test_args.__dict__.update(resume=False, auto_resume=True)  # existing run -> resumed, nothing re-run
    require(run_benchmark(method, test_args) == EXIT_OK and test_args.resume, "--auto-resume did not resume")
    require(len((test_args.run_dir / "results.jsonl").read_text().splitlines()) == len(rows), "--auto-resume duplicated results")
    test_args.__dict__.update(resume=False, auto_resume=False, overwrite=True, seed=args.seed + 7)  # fresh run, new config
    require(run_benchmark(method, test_args) == EXIT_OK, "--overwrite run failed")
    require(len((test_args.run_dir / "results.jsonl").read_text().splitlines()) == len(rows), "--overwrite kept old results")
    test_args.__dict__.update(overwrite=False, resume=True, seed=args.seed)
    try:
        run_benchmark(method, test_args)
    except FinpitError:
        pass
    else:
        raise FinpitError("A changed configuration was accepted on resume")
    setup_logging(args.log_level)
