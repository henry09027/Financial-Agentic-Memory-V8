#!/usr/bin/env python3
"""Step 2a: generate the 3-level EDGAR evidence-retrieval benchmark (rule-based; pyarrow for Parquet output).

    python generate_edgar_benchmark.py
    python generate_edgar_benchmark.py --max-candidates-per-level 100000 --overwrite
    python generate_edgar_benchmark.py --self-test

Input : artifacts/raw/edgar_facts.json (download_edgar.py; must be status=complete unless --allow-partial)
Output: artifacts/benchmarks/edgar.parquet                     (all examples)
        artifacts/benchmarks/edgar.audit.parquet               (logged candidates)
        artifacts/benchmarks/edgar.metadata.parquet            (run information, complete level x size matrix)
        (v7 writes no filtered subsets: the full benchmark is already the balanced matrix)

Templates (QUESTION_DESIGN v6, one per level). Every question = PREAMBLE + template body. A "fiscal year ending
in YYYY" is a period of 350-378 days whose end date falls in calendar year YYYY; the "latest version" of a figure
is its record with the most recent filed date as of the cutoff.
  L1_filing_lookup         (1 gold)  one metric, one period, one named filing; no cutoff; the period has >= 2
                                     versions with distinct values
  L2_latest_two_companies  (2 gold)  latest version of one metric's fiscal-year figure for two companies; which is higher
  L3_two_metric_growth     (4 gold)  latest versions of two metrics in two fiscal years for one company; which grew faster

v7 contexts (default; --context-sizes, --questions-per-level): each level gets exactly --questions-per-level base
questions (default 50), each emitted at every size of --context-sizes (default 10 50 100 500 1000), so 750 examples per
domain; a base question whose largest context cannot be filled, or any of whose variants fails, is rejected whole.
The three templates are unchanged. The distractor pool of a question is:
  tier 0  the rule-defined hard traps of the legacy generator (types below), each given a category
  tier 1  real eligible records of the question companies, of the gold metrics and of the whole snapshot, scanned from a
          per-question rotation of the fixed evidence_id order, up to --max-context-size (default 1000) per category
A gold figure's visible history is (cik, item, unit, start, end) with the gold's concept. Every distractor has exactly
one category (diagnostics.distractor_categories; the top-level category ID lists):
  stale        a version of a gold history filed before the gold (L1) / before the selected latest version (L2/L3)
  look_ahead   a version of a gold history filed after the gold (L1) / after the cutoff (L2/L3)
  same_company a question company's record of another metric or period
  same_item    another company's record of a gold metric
  random       another company's record of another metric
Excluded: alternate concepts on a gold history or of a gold metric of a question company, (L2/L3) other annual periods of
a gold metric of a question company in a queried fiscal year, same-day and equal-value versions of a gold, and on every
other visible history every concept but one (the one with most versions, then smallest name), so concept, which
retrievers cannot see, never separates two records of one context. Background (tier 1) records need not differ from
the gold in value; they pair with a gold slot only when comparable (random: never), and answer flips are computed only
on those pairs. diagnostics.post_cutoff_ids lists every record filed after the cutoff. build_balanced_ladder
(pipeline_common) orders the pool so contexts nest and categories stay balanced; in hard mode the post-cutoff version
(REQUIRED_TRAPS) and an answer-flipping hard trap are placed first. Category annotations are never visible to retrievers.

Legacy contexts (only when a Namespace has no context_sizes, e.g. old self-tests): distractor ladder with radius anchors
and fills, as in v6; legacy distractor types:
  L1  version: other filings of the same figure (earlier and later) | period: the same metric for other periods
      in the same filing | series: other metrics for the same period in the same filing (--series-distractors) |
      entity: the same metric and period from other companies, all versions (--entity-distractors companies)
  L2  version: earlier versions | post_cutoff: the first version after the cutoff | period: adjacent fiscal years
      and quarterly/YTD periods ending in the fiscal year | series: other metrics for the same fiscal year | entity:
      third companies' figure (--entity-distractors companies)
  L3  version | post_cutoff | period: fiscal years just outside and between the two, and quarterly/YTD periods
      ending in either | series: third metrics in the same two fiscal years

Hardness (--hardness, default hard; standard = the earlier generator):
  L2/L3 cutoffs fall strictly between two filings of a gold series whose values differ, on no filing day of the
  question's series; that later version is in every context (post_cutoff, required), so "newest record of the series"
  is wrong. Every context holds an answer-flipping hard trap (version, post_cutoff or period; another company or
  metric never counts), and within each radius ring hard distractors rank first. --max-margin F keeps only L2/L3
  questions whose compared values (L2) or growth rates (L3) differ by at most F of the larger.
  diagnostics.traps lists the flipping hard-trap types of each context.

Proposals use no random numbers: proposal n of a level picks its series, filing, companies, fiscal years and
cutoff from SHA-256 of (level, n) among units that have the needed data; --max-candidates-per-level proposals
are tried per level.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import copy
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
import re
import tempfile

from download_edgar import CONCEPTS
from pipeline_common import (BENCHMARK_CODEC, DEFAULT_PATHS, EDGAR_EVIDENCE_SCHEMA as SCHEMA, GOLD_CONTRACT_VERSION,
                             LEVELS, AuditLog, CandidateRejected, DeterministicStream, ExampleSink, FamilyChecker, Ladder,
                             ParquetSpoolWriter, PipelineError, add_generator_arguments, audit_path_for, base_identifier,
                             benchmark_metadata, check_output, check_parquet_support, compose_question, decimal_text,
                             build_ladder, check_fill_rules, exclusive_lock, hardness, margin_ok, filter_all, plan_fills, StratumTarget, filtered_paths, generator_config, get_logger, make_example,
                             metadata_path_for, open_raw_input, publish_benchmark, quiet, reference, require, retriever_payload, run_main,
                             self_test_filter, setup_logging, short_id, stable_hash, stable_order, stable_pick,
                             validate_generator_args, verify_common_example)
from pipeline_common import (balance_diagnostics, build_balanced_ladder, distractor_categories, emit_fixed_family,
                             require_complete_generation, stable_index, v7_mode)
from pipeline_common import FamilyCandidate, generate_selected_families

LOG = get_logger("generate_edgar_benchmark")
DOMAIN = "edgar"
GENERATOR_VERSION = "edgar-generator-v7-balanced"  # legacy path (no context_sizes) = v6 ladder
KEY = ("cik", "taxonomy", "concept", "unit", "start", "end")
FORMS = ("10-K", "10-K/A", "10-Q", "10-Q/A")
ANNUAL_DAYS = (350, 378)
MAX_FY_GAP = 3
DEFAULT_ENTITY_DISTRACTORS = 15
DEFAULT_SERIES_DISTRACTORS = 20
# L3 metric pairs with an economic reading (metric_1 vs metric_2); only pairs a company reports are used.
METRIC_PAIRS = (
    ("revenue", "cost_of_revenue"),                              # gross-margin pressure
    ("revenue", "selling_general_and_administrative_expense"),   # operating leverage
    ("revenue", "research_and_development_expense"),             # R&D intensity
    ("revenue", "operating_income"),                             # operating leverage
    ("revenue", "net_income"),
    ("net_income", "operating_cash_flow"),                       # earnings quality
    ("operating_cash_flow", "capital_expenditure"),              # reinvestment
    ("gross_profit", "selling_general_and_administrative_expense"),
)
# Hard traps: another version, a later (post-cutoff) version or another period of a gold figure. series (another
# metric) and entity (another company) distractors are ruled out by reading one field, so they never count as traps.
HARD_TYPES = frozenset({"version", "post_cutoff", "period"})
REQUIRED_TRAPS = {2: frozenset({"post_cutoff"}), 3: frozenset({"post_cutoff"})}  # hard mode
DEFAULT_MAX_CONTEXT_SIZE_V7 = 1000
CATEGORY_RULES = {
    "stale": "a version of a gold figure (same company, metric, unit, period and concept) filed before the gold (L1) "
             "or before the selected latest version (L2/L3); same-day and equal-value versions are excluded",
    "look_ahead": "a version of a gold figure filed after the gold (L1) or after the cutoff (L2/L3); equal-value "
                  "versions are excluded",
    "same_company": "a question company's record of another metric or another period; alternate concepts of a gold "
                    "metric and (L2/L3) other annual periods of a gold metric in a queried fiscal year are excluded",
    "same_item": "another company's record of a gold metric",
    "random": "another company's record of another metric",
}
FACET_UNIVERSE = {"pair": len(METRIC_PAIRS)}  # facet types with a small fixed vocabulary (see facet_cap)
TEMPLATES = {"L1_filing_lookup": 1, "L2_latest_two_companies": 2, "L3_two_metric_growth": 3}
TEMPLATE_BY_LEVEL = {level: name for name, level in TEMPLATES.items()}
PREAMBLE = ("Rules: Each record is one value of one financial metric, for one company and one period, as reported in "
            "one SEC filing (10-K, 10-K/A, 10-Q or 10-Q/A). The same period can be reported in several filings with "
            "different values; each is a version. A \"fiscal year ending in YYYY\" is a period of 350 to 378 days whose "
            "end date falls in calendar year YYYY. \"As of\" a date means filings filed on or before that date. The "
            "\"latest version\" of a figure is the record for that exact company, metric, unit and period with the most "
            "recent filed date as of the cutoff. Return only the IDs of the records needed to answer; do not compute "
            "the answer.")


def series(row: dict) -> tuple:
    return tuple(row[field] for field in KEY)


def visible_key(row: dict) -> tuple:
    """What a retriever can see of a record's history: concept is hidden, item is shown."""
    return (row["cik"], row["item"], row["unit"], row["start"], row["end"])


def series_visible_key(key: tuple) -> tuple:
    cik, _, concept, unit, start, end = key
    return (cik, CONCEPTS[concept][0], unit, start, end)


def is_v7(args) -> bool:
    """v7 balanced fixed-size contexts when args.context_sizes is set; otherwise the legacy ladder generator."""
    return v7_mode(args)


def level_stopping(stopping: dict) -> dict:
    """Generator.stopping is keyed "L1".."L3"; require_complete_generation reads integer levels."""
    return {int(name[1:]): report for name, report in stopping.items()}


def number(row: dict) -> Fraction:
    value = row["val"]
    if isinstance(value, bool) or value is None:
        raise ValueError("Missing or non-numeric value")
    parsed = Decimal(str(value))
    if not parsed.is_finite():
        raise ValueError("Nonfinite value")
    return Fraction(parsed)


def duration(start: str, end: str) -> int:
    return (date.fromisoformat(end) - date.fromisoformat(start)).days + 1


def fiscal_year(start: str, end: str) -> int | None:
    """End year of an annual (350-378 day) period, else None."""
    return int(end[:4]) if ANNUAL_DAYS[0] <= duration(start, end) <= ANNUAL_DAYS[1] else None


def metric_text(item: str) -> str:
    return item.replace("_", " ")


def ordinal(day: str) -> int:
    return date.fromisoformat(day).toordinal()


class Dataset:
    def __init__(self, records, id_width: int):
        self.audit = Counter()
        groups, conflicts, registry = defaultdict(dict), set(), {}
        self.entities: dict[str, dict] = {}
        for row in records:
            self.audit["input_rows"] += 1
            if not isinstance(row, dict):
                raise PipelineError("Every source record must be an object")
            concept = row.get("concept")
            if row.get("taxonomy") != "us-gaap" or concept not in CONCEPTS:
                self.audit["outside_scope"] += 1
                continue
            item, unit = CONCEPTS[concept]
            if row.get("unit") != unit:
                self.audit["wrong_unit"] += 1
                continue
            try:
                cik = str(row["cik"])
                if not re.fullmatch(r"[0-9]{10}", cik) or int(cik) == 0:
                    raise ValueError("Bad CIK")
                accession = row["accn"]
                if not isinstance(accession, str) or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
                    raise ValueError("Bad accession")
                start, end, filed = (date.fromisoformat(row[field]) for field in ("start", "end", "filed"))
                if not start <= end <= filed:
                    raise ValueError("Invalid dates")
                if not isinstance(row.get("ticker"), str) or not row["ticker"]:
                    raise ValueError("Missing ticker")
                canonical = {"cik": cik, "ticker": row["ticker"], "entity_name": row.get("entity_name") or row["ticker"],
                             "taxonomy": "us-gaap", "concept": concept, "item": item,
                             "unit": unit, "start": start.isoformat(), "end": end.isoformat(), "val": row.get("val"),
                             "accn": accession, "form": row.get("form"), "filed": filed.isoformat()}
                number(canonical)
                if canonical["form"] not in FORMS:
                    raise ValueError("Unsupported form")
            except (KeyError, ValueError, TypeError, InvalidOperation):
                self.audit["invalid_rows"] += 1
                continue
            self.entities.setdefault(cik, {"cik": cik, "ticker": canonical["ticker"], "name": canonical["entity_name"]})
            key = series(canonical)
            if accession in groups[key]:
                prior = groups[key][accession]
                if any(prior[field] != canonical[field] for field in ("val", "filed", "form")):
                    conflicts.add(key)
                self.audit["duplicate_accession_rows"] += 1
                continue
            canonical["evidence_id"] = short_id("e_", stable_hash(canonical), registry, id_width)
            groups[key][accession] = canonical
        self.histories: dict[tuple, list[dict]] = {}
        for key, rows in groups.items():
            history = sorted(rows.values(), key=lambda record: (record["filed"], record["accn"]))
            if key in conflicts or len({record["filed"] for record in history}) != len(history):
                self.audit["ambiguous_series"] += 1
                continue
            self.histories[key] = history
        require(self.histories, "No eligible evidence remains after filtering")
        # Indexes used by proposals and distractor pools (the resolvers never use them).
        self.by_cik_item = defaultdict(list)
        self.annual = defaultdict(list)       # (cik, item, fy) -> annual series keys
        self.subannual = defaultdict(list)    # (cik, item, fy) -> shorter series keys ending in fy
        self.by_filing_concept = defaultdict(list)  # (cik, concept, unit, accn) -> records
        self.by_filing_period = defaultdict(list)   # (cik, accn, start, end) -> records
        self.by_item_period = defaultdict(list)     # (item, unit, start, end) -> series keys of every company
        for key, history in sorted(self.histories.items()):
            cik, _, concept, unit, start, end = key
            item = CONCEPTS[concept][0]
            self.by_cik_item[(cik, item)].append(key)
            self.by_item_period[(item, unit, start, end)].append(key)
            year = fiscal_year(start, end)
            (self.annual if year is not None else self.subannual)[(cik, item, year or int(end[:4]))].append(key)
            for record in history:
                self.by_filing_concept[(cik, concept, unit, record["accn"])].append(record)
                self.by_filing_period[(cik, record["accn"], start, end)].append(record)
        self.revised = sorted(key for key, history in self.histories.items() if len({number(row) for row in history}) > 1)
        self.item_fy = defaultdict(list)       # (item, fy) -> companies with exactly one annual series
        self.cik_fys = defaultdict(dict)       # cik -> item -> sorted fiscal years with exactly one annual series
        for (cik, item, year), keys in sorted(self.annual.items()):
            if len(keys) == 1:
                self.item_fy[(item, year)].append(cik)
                self.cik_fys[cik].setdefault(item, []).append(year)
        self.l2_units = sorted(unit for unit, ciks in self.item_fy.items() if len(ciks) >= 2)
        self.l3_units = []
        for cik in sorted(self.cik_fys):
            for pair in METRIC_PAIRS:
                common = sorted(set(self.cik_fys[cik].get(pair[0], [])) & set(self.cik_fys[cik].get(pair[1], [])))
                if any(later - earlier <= MAX_FY_GAP for earlier, later in zip(common, common[1:])):
                    self.l3_units.append((cik, pair))
        self.data_end = max(history[-1]["filed"] for history in self.histories.values())
        self.audit.update(eligible_series=len(self.histories), eligible_records=sum(map(len, self.histories.values())),
                          revised_series=len(self.revised), l2_units=len(self.l2_units), l3_units=len(self.l3_units))
        self.snapshot = stable_hash(sorted(registry.values()))

    def unique_annual(self, cik: str, item: str, year: int) -> tuple | None:
        keys = self.annual.get((cik, item, year), [])
        return keys[0] if len(keys) == 1 else None

    def latest(self, key: tuple | None, cutoff: str) -> dict | None:
        if key is None:
            return None
        rows = [row for row in self.histories[key] if row["filed"] <= cutoff]
        return rows[-1] if rows else None

    def first_after(self, key: tuple, cutoff: str) -> dict | None:
        return next((row for row in self.histories[key] if row["filed"] > cutoff), None)

    def records_for(self, cik: str, items) -> list[dict]:
        return [row for item in items for key in self.by_cik_item.get((cik, item), []) for row in self.histories[key]]

    # -- v7 broad sources (built once, lazily) ---------------------------------
    def canonical_concepts(self) -> dict[tuple, str]:
        """visible history key (cik, item, unit, start, end) -> the one concept a context may show for it: the concept
        with the most versions, then the smallest name. Questions override it with the gold concept on gold keys."""
        if getattr(self, "_canonical", None) is None:
            best = {}
            for key, history in self.histories.items():
                visible = series_visible_key(key)
                rank = (-len(history), key[2])
                if visible not in best or rank < best[visible][0]:
                    best[visible] = (rank, key[2])
            self._canonical = {visible: concept for visible, (_, concept) in best.items()}
        return self._canonical

    def broad_index(self) -> tuple[list[dict], dict, dict]:
        """Every record, per company and per item, sorted by evidence_id (a content hash: a fixed pseudo-random order)."""
        if getattr(self, "_broad", None) is None:
            ordered = sorted((row for history in self.histories.values() for row in history),
                             key=lambda row: row["evidence_id"])
            by_cik, by_item = defaultdict(list), defaultdict(list)
            for row in ordered:
                by_cik[row["cik"]].append(row)
                by_item[row["item"]].append(row)
            self._broad = (ordered, dict(by_cik), dict(by_item))
        return self._broad


# ---------------------------------------------------------------------------
# Gold resolution, implementation 1: procedural, returns gold records in slot order
# ---------------------------------------------------------------------------
def branches(level: int, params: dict) -> list[tuple[str, str, int]]:
    if level == 2:
        return [(cik, params["item"], params["fy"]) for cik in params["ciks"]]
    return [(params["cik"], item, year) for item in params["items"] for year in (params["fy_start"], params["fy_end"])]


def resolve_slots(records: list[dict], level: int, params: dict) -> list[dict]:
    if level == 1:
        target = tuple(params["series"])
        rows = [row for row in records if series(row) == target and row["accn"] == params["accession"]]
        if len(rows) != 1:
            raise CandidateRejected("missing_or_ambiguous_record")
        return rows
    slots = []
    for cik, item, year in branches(level, params):
        rows = [row for row in records if row["cik"] == cik and row["item"] == item and row["filed"] <= params["cutoff"]
                and fiscal_year(row["start"], row["end"]) == year]
        if not rows:
            raise CandidateRejected("missing_endpoint")
        if len({(row["concept"], row["start"], row["end"]) for row in rows}) != 1:
            raise CandidateRejected("ambiguous_annual_period")
        newest = max(row["filed"] for row in rows)
        rows = [row for row in rows if row["filed"] == newest]
        if len(rows) != 1:
            raise CandidateRejected("ambiguous_endpoint")
        slots.append(rows[0])
    outcome = decision(level, slots)
    if outcome == "tie":
        raise CandidateRejected("tied_comparison")
    if outcome == "undefined":
        raise CandidateRejected("nonpositive_baseline")
    return slots


def scores(level: int, slots: list[dict]) -> list[Fraction]:
    """The two compared scores of an L2/L3 question: values (L2) or growth end / start - 1 (L3)."""
    if level == 2:
        return [number(slot) for slot in slots]
    return [number(slots[index + 1]) / number(slots[index]) - 1 for index in (0, 2)]


def decision(level: int, slots: list[dict]):
    """The answer-determining outcome of a slot assignment (used for the answer-flip rule)."""
    if level == 1:
        return number(slots[0])
    if level == 2:
        values = [number(slot) for slot in slots]
    else:
        values = []
        for index in (0, 2):
            base = number(slots[index])
            if base <= 0:
                return "undefined"
            values.append(number(slots[index + 1]) / base)
    return "tie" if values[0] == values[1] else (0 if values[0] > values[1] else 1)


def valid_outcome(level: int, outcome) -> bool:
    """A real answer: L1 a number; L2/L3 a winning side (0 or 1), never "tie" or "undefined"."""
    if level == 1:
        return outcome is not None and not isinstance(outcome, str)
    return outcome in (0, 1) and not isinstance(outcome, bool)


def answer_flips(level: int, baseline, swapped: list[dict]) -> bool:
    """Swapping a distractor in flips the answer only when it yields a different VALID outcome; a tie or an undefined
    (non-positive base) growth is not an opposite answer."""
    try:
        outcome = decision(level, swapped)
    except (ArithmeticError, TypeError, ValueError):
        return False
    return valid_outcome(level, baseline) and valid_outcome(level, outcome) and outcome != baseline


# ---------------------------------------------------------------------------
# Gold resolution, implementation 2: structured contract + independent evaluator
# ---------------------------------------------------------------------------
def contract(level: int, params: dict) -> dict:
    if level == 1:
        selections = [{"filters": {**dict(zip(KEY, params["series"])), "accn": params["accession"]}, "mode": "exactly_one"}]
        comparison = None
    else:
        selections = [{"filters": {"cik": cik, "item": item}, "fiscal_year_end": year,
                       "annual_days": list(ANNUAL_DAYS), "mode": "latest_filed"} for cik, item, year in branches(level, params)]
        comparison = ({"rule": "higher_value", "slots": [[0], [1]]} if level == 2 else
                      {"rule": "higher_growth", "growth": "end / start - 1, start > 0", "slots": [[0, 1], [2, 3]]})
    return {"version": GOLD_CONTRACT_VERSION, "domain": DOMAIN, "template_id": TEMPLATE_BY_LEVEL[level], "difficulty": level,
            "parameters": params,
            "cutoff_filter": None if params.get("cutoff") is None else {"field": "filed", "operator": "<=", "value": params["cutoff"]},
            "temporal_order": "filed", "tie_policy": "reject", "combine": "UNION_DISTINCT",
            "selections": selections, "comparison": comparison, "expected_gold_count": {1: 1, 2: 2, 3: 4}[level]}


def evaluate_contract(records: list[dict], specification: dict) -> set:
    """Independent selection implementation; never calls resolve_slots()."""
    require(specification["version"] == GOLD_CONTRACT_VERSION and specification["combine"] == "UNION_DISTINCT",
            "Unsupported gold contract")
    cutoff = specification["cutoff_filter"]["value"] if specification["cutoff_filter"] else None
    chosen = []
    for selection in specification["selections"]:
        matches = [row for row in records if all(row[field] == value for field, value in selection["filters"].items())
                   and (cutoff is None or row["filed"] <= cutoff)]
        if selection["mode"] == "latest_filed":
            low, high = selection["annual_days"]
            matches = [row for row in matches if low <= duration(row["start"], row["end"]) <= high
                       and int(row["end"][:4]) == selection["fiscal_year_end"]]
            if len({(row["concept"], row["start"], row["end"]) for row in matches}) > 1:
                raise CandidateRejected("ambiguous_annual_period")
            matches.sort(key=lambda row: row["filed"], reverse=True)
            if len(matches) > 1 and matches[0]["filed"] == matches[1]["filed"]:
                raise CandidateRejected("ambiguous_endpoint")
            matches = matches[:1]
        if len(matches) != 1:
            raise CandidateRejected("missing_or_ambiguous_record")
        chosen.append(matches[0])
    comparison = specification["comparison"]
    if comparison is not None:
        scores = []
        for slots in comparison["slots"]:
            if len(slots) == 1:
                scores.append(number(chosen[slots[0]]))
            else:
                start, end = (number(chosen[index]) for index in slots)
                if start <= 0:
                    raise CandidateRejected("nonpositive_baseline")
                scores.append((end - start) / start)
        if scores[0] == scores[1]:
            raise CandidateRejected("tied_comparison")
    gold = {row["evidence_id"] for row in chosen}
    require(len(gold) == specification["expected_gold_count"], "incorrect_gold_count")
    return gold


# ---------------------------------------------------------------------------
# Questions and answers
# ---------------------------------------------------------------------------
def company_text(entity: dict) -> str:
    return f"{entity['name']} ({entity['ticker']})"


def question_text(level: int, params: dict) -> str:
    if level == 1:
        key = params["series"]
        body = (f"In the {params['form']} filed on {params['filed']} (accession {params['accession']}), what "
                f"{metric_text(params['item'])} did {company_text(params['entity'])} report for the period {key[4]} to "
                f"{key[5]}? Return the ID of the 1 record needed.")
    elif level == 2:
        company_a, company_b = (company_text(entity) for entity in params["entities"])
        body = (f"As of {params['cutoff']}, using the latest version of each figure, which reported the higher "
                f"{metric_text(params['item'])} for its fiscal year ending in {params['fy']}: {company_a} or {company_b}? "
                "Return the IDs of the 2 records needed.")
    else:
        metric_1, metric_2 = (metric_text(item) for item in params["items"])
        body = (f"As of {params['cutoff']}, using the latest version of each figure, did "
                f"{company_text(params['entity'])}'s {metric_1} grow faster or slower than its {metric_2} from its fiscal "
                f"year ending in {params['fy_start']} to its fiscal year ending in {params['fy_end']}? "
                "Return the IDs of the 4 records needed.")
    return compose_question(PREAMBLE, body)


def private_answer(level: int, slots: list[dict]) -> dict:
    def describe(row):
        return {"cik": row["cik"], "item": row["item"], "start": row["start"], "end": row["end"], "accn": row["accn"],
                "filed": row["filed"], "value": decimal_text(number(row))}

    if level == 1:
        return {"value": decimal_text(number(slots[0]))}
    if level == 2:
        return {"figures": [describe(slot) for slot in slots], "higher_cik": slots[decision(2, slots)]["cik"]}
    growth = {}
    for index in (0, 2):
        start, end = number(slots[index]), number(slots[index + 1])
        growth[slots[index]["item"]] = {"start": describe(slots[index]), "end": describe(slots[index + 1]),
                                        "growth_pct": decimal_text(100 * (end - start) / start)}
    faster = slots[2 * decision(3, slots)]["item"]
    return {"growth": growth, "faster_metric": faster, "metric_1_grew_faster": faster == slots[0]["item"]}


# ---------------------------------------------------------------------------
# Generation
# ---------------------------------------------------------------------------
class Generator:
    def __init__(self, dataset: Dataset, args):
        self.data, self.args = dataset, args

    # -- proposals ----------------------------------------------------------
    def cutoff_for(self, keys: list[tuple], key: list) -> str:
        """Standard: a filing day on or after the first filing of every series, from the union of their filing days.
        Hard: a day strictly between two consecutive filings of one series whose values differ, and on no filing day
        of any of the series, so the stated date names no record and that series has a different later version."""
        floor = max(self.data.histories[item][0]["filed"] for item in keys)
        days = {row["filed"] for item in keys for row in self.data.histories[item]}
        if hardness(self.args) != "hard":
            return stable_pick(sorted(day for day in days if day >= floor), *key, "cutoff")
        intervals = sorted({(earlier["filed"], later["filed"]) for item in keys
                            for earlier, later in zip(self.data.histories[item], self.data.histories[item][1:])
                            if earlier["filed"] >= floor and number(earlier) != number(later)
                            and ordinal(later["filed"]) - ordinal(earlier["filed"]) > 1})
        if not intervals:
            raise CandidateRejected("no_revision_after_cutoff")
        earlier, later = stable_pick(intervals, *key, "cutoff_interval")
        choices = [day for day in (date.fromordinal(number_).isoformat()
                                   for number_ in range(ordinal(earlier) + 1, ordinal(later))) if day not in days]
        if not choices:
            raise CandidateRejected("no_cutoff_between_filings")
        return stable_pick(choices, *key, "cutoff")

    def proposal(self, level: int, attempt: int) -> dict:
        data, key = self.data, [DOMAIN, TEMPLATE_BY_LEVEL[level], attempt]
        if level == 1:
            if not data.revised:
                raise CandidateRejected("no_revised_series")
            series_key = stable_pick(data.revised, *key, "series")
            record = stable_pick(data.histories[series_key], *key, "filing")
            return {"entity": data.entities[series_key[0]], "item": CONCEPTS[series_key[2]][0], "series": list(series_key),
                    "accession": record["accn"], "form": record["form"], "filed": record["filed"], "cutoff": None}
        if level == 2:
            if not data.l2_units:
                raise CandidateRejected("no_l2_unit")
            item, year = stable_pick(data.l2_units, *key, "unit")
            ciks = data.item_fy[(item, year)]
            first = stable_pick(ciks, *key, "company_a")
            second = stable_pick([cik for cik in ciks if cik != first], *key, "company_b")
            keys = [data.unique_annual(cik, item, year) for cik in (first, second)]
            return {"item": item, "fy": year, "ciks": [first, second],
                    "entities": [data.entities[first], data.entities[second]], "cutoff": self.cutoff_for(keys, key)}
        if not data.l3_units:
            raise CandidateRejected("no_l3_unit")
        cik, items = stable_pick(data.l3_units, *key, "unit")
        common = sorted(set(data.cik_fys[cik][items[0]]) & set(data.cik_fys[cik][items[1]]))
        ends = [year for year in common if any(year - MAX_FY_GAP <= other < year for other in common)]
        if not ends:  # unreachable after the l3_units filter; kept as a guard
            raise CandidateRejected("no_fiscal_year_pair_within_gap")
        end = stable_pick(ends, *key, "fy_end")
        start = stable_pick([year for year in common if end - MAX_FY_GAP <= year < end], *key, "fy_start")
        keys = [data.unique_annual(cik, item, year) for item in items for year in (start, end)]
        return {"cik": cik, "entity": data.entities[cik], "items": list(items), "fy_start": start, "fy_end": end,
                "cutoff": self.cutoff_for(keys, key)}

    def source_history(self, level: int, params: dict) -> list[dict]:
        if level == 1:
            key = tuple(params["series"])
            return self.data.records_for(key[0], [CONCEPTS[key[2]][0]])
        if level == 2:
            return [row for cik in params["ciks"] for row in self.data.records_for(cik, [params["item"]])]
        return self.data.records_for(params["cik"], params["items"])

    def screen(self, level: int, params: dict) -> tuple[list[dict], list[dict], dict, dict]:
        """Resolve gold on the full history with both implementations; raises CandidateRejected."""
        history = self.source_history(level, params)
        slots = resolve_slots(history, level, params)
        if level == 1:
            gold = slots[0]
            if len({number(row) for row in self.data.histories[series(gold)]}) < 2:
                raise CandidateRejected("no_distinct_versions")
            if any(row["item"] == gold["item"] and row["concept"] != gold["concept"]
                   for row in self.data.by_filing_period[(gold["cik"], gold["accn"], gold["start"], gold["end"])]):
                raise CandidateRejected("ambiguous_metric_concept")
        if level > 1 and not margin_ok(scores(level, slots), self.args):
            raise CandidateRejected("margin_too_wide")
        specification = contract(level, params)
        require(evaluate_contract(history, specification) == {slot["evidence_id"] for slot in slots},
                "Independent source gold mismatch")
        return history, slots, specification, private_answer(level, slots)

    # -- distractor pool ----------------------------------------------------
    def distractor_pool(self, level: int, params: dict, slots: list[dict]) -> list[tuple[dict, str, list[int]]]:
        data, out, seen = self.data, [], {slot["evidence_id"] for slot in slots}
        key = [DOMAIN, level, stable_hash(params)]

        def add(record, kind, candidates):
            if record is not None and record["evidence_id"] not in seen:
                seen.add(record["evidence_id"])
                out.append((record, kind, candidates))

        def limited(options, purpose, limit):
            return sorted(options, key=lambda option: stable_hash(key + [purpose, option]))[:limit]

        if level == 1:
            gold = slots[0]
            for record in data.histories[series(gold)]:
                add(record, "version", [0])
            for record in data.by_filing_concept[(gold["cik"], gold["concept"], gold["unit"], gold["accn"])]:
                if (record["start"], record["end"]) != (gold["start"], gold["end"]):
                    add(record, "period", [0])
            others = {record["item"]: record for record in data.by_filing_period[(gold["cik"], gold["accn"], gold["start"], gold["end"])]
                      if record["item"] != gold["item"]}
            for item in limited(others, "series", self.args.series_distractors):
                add(others[item], "series", [0])
            # entity: the same metric and exact period from other companies, every version; companies ranked by
            # their nearest filing to the gold, so a wider radius adds filings smoothly.
            gold_day, ranked = ordinal(gold["filed"]), {}
            for other in data.by_item_period[(gold["item"], gold["unit"], gold["start"], gold["end"])]:
                if other[0] == gold["cik"]:
                    continue
                gap = min(abs(ordinal(row["filed"]) - gold_day) for row in data.histories[other])
                ranked.setdefault(other[0], []).append((gap, other))
            companies = sorted(ranked, key=lambda cik: (min(gap for gap, _ in ranked[cik]), stable_hash(key + ["entity", cik])))
            for cik in companies[:self.args.entity_distractors]:
                for _, other in sorted(ranked[cik]):
                    for record in data.histories[other]:
                        add(record, "entity", [0])
            return out
        cutoff = params["cutoff"]
        for index, slot in enumerate(slots):  # versions of every gold figure
            for record in data.histories[series(slot)]:
                if record["filed"] <= cutoff:
                    add(record, "version", [index])
            if self.args.include_post_cutoff:
                add(data.first_after(series(slot), cutoff), "post_cutoff", [index])

        def same_concept_latest(cik, item, year, concept, annual=True):
            keys = data.annual.get((cik, item, year), []) if annual else data.subannual.get((cik, item, year), [])
            return [data.latest(found, cutoff) for found in keys if found[2] == concept]

        if level == 2:
            item, year = params["item"], params["fy"]
            for index, slot in enumerate(slots):
                cik, concept = slot["cik"], slot["concept"]
                for adjacent in (year - 1, year + 1):
                    for record in same_concept_latest(cik, item, adjacent, concept):
                        add(record, "period", [index])
                for record in same_concept_latest(cik, item, year, concept, annual=False):
                    add(record, "period", [index])
                others = {}
                for other in data.cik_fys[cik]:
                    found = data.unique_annual(cik, other, year)
                    if other != item and found is not None and found[4:] == series(slot)[4:]:
                        others[other] = found
                for other in limited(others, ("series", index), self.args.series_distractors):
                    for record in data.histories[others[other]]:  # every version as of the cutoff
                        if record["filed"] <= cutoff:
                            add(record, "series", [index])
            gold_days = [ordinal(slot["filed"]) for slot in slots]
            ranked = []
            for cik in data.item_fy[(item, year)]:
                if cik in params["ciks"]:
                    continue
                versions = [row for row in data.histories[data.unique_annual(cik, item, year)] if row["filed"] <= cutoff]
                if versions:
                    gap = min(abs(ordinal(row["filed"]) - day) for row in versions for day in gold_days)
                    ranked.append((gap, stable_hash(key + ["entity", cik]), versions))
            for _, _, versions in sorted(ranked, key=lambda entry: entry[:2])[:self.args.entity_distractors]:
                for record in versions:  # every version as of the cutoff
                    add(record, "entity", [0, 1])
            return out
        cik, items, start, end = params["cik"], params["items"], params["fy_start"], params["fy_end"]
        for position, item in enumerate(items):
            first_slot, last_slot = 2 * position, 2 * position + 1
            concept = slots[first_slot]["concept"]
            for record in same_concept_latest(cik, item, start - 1, concept):
                add(record, "period", [first_slot])
            for record in same_concept_latest(cik, item, end + 1, concept):
                add(record, "period", [last_slot])
            for between in range(start + 1, end):
                for record in same_concept_latest(cik, item, between, concept):
                    add(record, "period", [first_slot, last_slot])
            for year, slot_index in ((start, first_slot), (end, last_slot)):
                for record in same_concept_latest(cik, item, year, concept, annual=False):
                    add(record, "period", [slot_index])
        others = {}
        for other in data.cik_fys[cik]:
            if other in items:
                continue
            found = [data.unique_annual(cik, other, year) for year in (start, end)]
            if all(found) and [entry[4:] for entry in found] == [series(slots[0])[4:], series(slots[1])[4:]]:
                others[other] = found
        for other in limited(others, "series", self.args.series_distractors):
            for found, candidates in ((others[other][0], [0, 2]), (others[other][1], [1, 3])):
                for record in data.histories[found]:  # every version as of the cutoff
                    if record["filed"] <= cutoff:
                        add(record, "series", candidates)
        return out

    def checked_pool(self, level: int, params: dict, slots: list[dict]) -> list[dict]:
        """The distractor's value differs from its paired gold; it pairs with the first candidate slot where swapping it
        in changes the answer, else the first slot whose value differs."""
        baseline, pool = decision(level, slots), []
        for record, kind, candidates in self.distractor_pool(level, params, slots):
            paired, flips = None, False
            for index in candidates:
                if number(record) == number(slots[index]):
                    continue
                swapped = list(slots)
                swapped[index] = record
                if answer_flips(level, baseline, swapped):
                    paired, flips = index, True
                    break
                if paired is None:
                    paired = index
            if paired is not None:
                pool.append({"record": record, "type": kind, "slot": paired, "flips": flips})
        return pool

    # -- v7 balanced pools ----------------------------------------------------
    def pair_slot(self, level: int, slots: list[dict], record: dict, candidates: list[int]) -> tuple[int | None, bool]:
        """First candidate slot where swapping the record in changes the answer, else the first candidate."""
        baseline, paired = decision(level, slots), None
        for index in candidates:
            swapped = list(slots)
            swapped[index] = record
            if answer_flips(level, baseline, swapped):
                return index, True
            if paired is None:
                paired = index
        return paired, False

    def frame(self, level: int, params: dict, slots: list[dict]) -> dict:
        """Per-question lookup sets used by classify (cached for the question last asked; pools scan thousands)."""
        token = (level, params.get("cutoff"), tuple(slot["evidence_id"] for slot in slots))
        cached = getattr(self, "_frame", None)
        if cached is None or cached[0] != token:
            years = set() if level == 1 else ({params["fy"]} if level == 2 else {params["fy_start"], params["fy_end"]})
            cached = self._frame = (token, {
                "ids": {slot["evidence_id"] for slot in slots},
                "gold_keys": {visible_key(slot): index for index, slot in enumerate(slots)},
                "gold_concepts": {(slot["cik"], slot["item"]): slot["concept"] for slot in slots},
                "ciks": {slot["cik"] for slot in slots}, "items": {slot["item"] for slot in slots}, "years": years})
        return cached[1]

    def classify(self, level: int, params: dict, slots: list[dict], record: dict) -> tuple[str, str, list[int]] | None:
        """(category, old-style type, candidate slots) of a record for this question, or None when excluded.
        Categories are exclusive; see CATEGORY_RULES."""
        frame = self.frame(level, params, slots)
        if record["evidence_id"] in frame["ids"]:
            return None
        visible = visible_key(record)
        gold_keys = frame["gold_keys"]
        if visible in gold_keys:                             # the exact visible history of a gold figure
            index = gold_keys[visible]
            gold = slots[index]
            if record["concept"] != gold["concept"] or record["filed"] == gold["filed"] or number(record) == number(gold):
                return None                                  # hidden alternate concept, same-day or equal-value version
            if level == 1:
                return ("stale" if record["filed"] < gold["filed"] else "look_ahead"), "version", [index]
            if record["filed"] < gold["filed"]:
                return "stale", "version", [index]
            if record["filed"] > params["cutoff"]:
                return "look_ahead", "post_cutoff", [index]
            return None                                      # unreachable: the gold is the latest as of the cutoff
        gold_concepts = frame["gold_concepts"]
        metric = (record["cik"], record["item"])
        if metric in gold_concepts:                          # a gold metric of a question company: gold concept wins
            if record["concept"] != gold_concepts[metric]:
                return None
            if level > 1 and fiscal_year(record["start"], record["end"]) in frame["years"]:
                return None                                  # another annual period would make the year ambiguous
        elif record["concept"] != self.data.canonical_concepts().get(visible, record["concept"]):
            return None                                      # one concept per visible history in every context
        period = (record["start"], record["end"])
        if record["cik"] in frame["ciks"]:
            if metric in gold_concepts:
                return "same_company", "period", [index for index, slot in enumerate(slots)
                                                  if (slot["cik"], slot["item"]) == metric]
            return "same_company", "series", [index for index, slot in enumerate(slots)
                                              if slot["cik"] == record["cik"] and (slot["start"], slot["end"]) == period]
        if record["item"] in frame["items"]:
            year = fiscal_year(*period)
            return "same_item", "entity", [index for index, slot in enumerate(slots) if slot["item"] == record["item"]
                                           and ((slot["start"], slot["end"]) == period
                                                or (level > 1 and year is not None
                                                    and fiscal_year(slot["start"], slot["end"]) == year))]
        return "random", "random", []

    def v7_pool(self, level: int, params: dict, slots: list[dict]) -> list[dict]:
        """Tier 0: the rule-defined checked pool (hard traps), each with its category. Tier 1: eligible real records
        of the question companies, of the gold metrics and of the whole snapshot, scanned from a per-question rotation
        of a fixed order, until each category holds max_context_size entries."""
        cap, pool, counts = self.args.max_context_size, [], Counter()
        seen = {slot["evidence_id"] for slot in slots}
        for entry in self.checked_pool(level, params, slots):
            found = self.classify(level, params, slots, entry["record"])
            if found is None or entry["record"]["evidence_id"] in seen:
                continue
            seen.add(entry["record"]["evidence_id"])
            counts[found[0]] += 1
            pool.append(dict(entry, category=found[0], tier=0))
        key = [DOMAIN, "v7", level, stable_hash(params)]

        def scan(rows, label, stop=None):
            if not rows:
                return
            offset = stable_index(len(rows), *key, label)
            for step in range(len(rows)):
                if stop is not None and counts[stop] >= cap:
                    return
                record = rows[(offset + step) % len(rows)]
                if record["evidence_id"] in seen:
                    continue
                found = self.classify(level, params, slots, record)
                if found is None or counts[found[0]] >= cap:
                    continue
                category, kind, candidates = found
                slot, flips = self.pair_slot(level, slots, record, candidates) if candidates else (None, False)
                seen.add(record["evidence_id"])
                counts[category] += 1
                pool.append({"record": record, "type": kind, "slot": slot, "flips": flips, "category": category, "tier": 1})

        ordered, by_cik, by_item = self.data.broad_index()
        for cik in sorted({slot["cik"] for slot in slots}):
            scan(by_cik.get(cik, []), ("cik", cik))
        for item in sorted({slot["item"] for slot in slots}):
            scan(by_item.get(item, []), ("item", item), stop="same_item")
        scan(ordered, "random", stop="random")
        return pool

    def v7_ladder(self, level: int, params: dict, slots: list[dict], base: str):
        hard = hardness(self.args) == "hard"
        return build_balanced_ladder(self.v7_pool(level, params, slots), [ordinal(slot["filed"]) for slot in slots],
                                     lambda record: ordinal(record["filed"]), len(slots), self.args.max_context_size,
                                     DOMAIN, base, hard_types=HARD_TYPES if hard else None,
                                     required_types=REQUIRED_TRAPS.get(level) if hard else None)

    def v7_variant(self, level: int, params: dict, slots: list[dict], base: str, specification: dict,
                   history: list[dict], ladder, size: int, frozen: list) -> tuple[dict | None, str]:
        gold_ids = [slot["evidence_id"] for slot in slots]
        chosen = ladder.chosen(size)
        rows = slots + [entry["record"] for entry in chosen]
        if len(rows) != size:
            return None, "insufficient_capacity"
        if not any(entry["flips"] for entry in chosen):
            return None, "no_flipping_distractor"
        concepts = defaultdict(set)
        for row in rows:
            concepts[visible_key(row)].add(row["concept"])
        if any(len(found) > 1 for found in concepts.values()):
            return None, "hidden_concept_ambiguity"
        try:
            if ([row["evidence_id"] for row in resolve_slots(rows, level, params)] != gold_ids
                    or evaluate_contract(rows, specification) != set(gold_ids)):
                return None, "context_gold_mismatch"
        except CandidateRejected as error:
            return None, str(error)
        categories = {entry["record"]["evidence_id"]: entry["category"] for entry in chosen}
        require(set(categories.values()) <= set(distractor_categories(DOMAIN)), "Unknown distractor category")
        balance = balance_diagnostics(ladder, size, DOMAIN, base)
        cutoff = params["cutoff"] or self.data.data_end
        gold_days = [ordinal(slot["filed"]) for slot in slots]
        diagnostics = {
            "item": params["item"] if level < 3 else "+".join(params["items"]), "variant": ladder.variant(size),
            "facets": self.facets(level, params), "hardness": hardness(self.args),
            "traps": sorted({entry["type"] for entry in chosen if entry["flips"] and entry["type"] in HARD_TYPES}),
            "distractor_types": {entry["record"]["evidence_id"]: entry["type"] for entry in chosen},
            "distractor_categories": categories,
            "category_counts": dict(sorted(Counter(categories.values()).items())),
            "paired_gold": {entry["record"]["evidence_id"]: gold_ids[entry["slot"]] for entry in chosen
                            if entry["slot"] is not None},
            "flipping_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["flips"]),
            "post_cutoff_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["record"]["filed"] > cutoff),
            "type_counts": dict(sorted(Counter(entry["type"] for entry in chosen).items())),
            "tier_counts": dict(sorted(Counter(str(entry["tier"]) for entry in chosen).items())),
            "balance": balance, "gold_slots": gold_ids, "source_history_count": len(history)}
        radius = max((min(abs(ordinal(entry["record"]["filed"]) - day) for day in gold_days) for entry in chosen), default=0)
        return make_example(
            example_id=f"{base}_{size}", base_id=base, domain=DOMAIN, difficulty=level, template_id=TEMPLATE_BY_LEVEL[level],
            entity_ciks=sorted({slot["cik"] for slot in slots}), question=question_text(level, params),
            cutoff=cutoff, context_size=size, gold_count=len(slots), gold_fraction=len(slots) / size,
            adjacency_radius_days=radius,
            evidence_list=stable_order([dict(row) for row in rows], lambda row: [base, size, row["evidence_id"]]),
            golden_evidence_ids=sorted(gold_ids), distractor_ids=sorted(categories),
            parameters=frozen[0], golden_conditions=frozen[1], private_answer=frozen[2],
            snapshot_hash=self.data.snapshot, diagnostics=diagnostics), "accepted"

    def v7_family(self, level: int, params: dict, slots: list[dict], base: str, specification: dict, answer: dict,
                  history: list[dict]) -> tuple[list[dict], list[dict]]:
        ladder = self.v7_ladder(level, params, slots, base)
        frozen = copy.deepcopy([params, specification, answer])
        return emit_fixed_family(ladder, self.args, lambda size: self.v7_variant(
            level, params, slots, base, specification, history, ladder, size, frozen))

    @staticmethod
    def facets(level: int, params: dict) -> list[str]:
        """Diversity keys capped per difficulty x size stratum when fills are chosen."""
        if level == 1:
            return [f"cik:{params['series'][0]}", f"item:{params['item']}"]
        if level == 2:
            return [f"item:{params['item']}"] + [f"cik:{cik}" for cik in params["ciks"]]
        # L3 metrics come from 8 METRIC_PAIRS (revenue is in 5), so the pair, not each metric, is the diversity key.
        return [f"cik:{params['cik']}", f"pair:{'+'.join(params['items'])}"]

    def ladder(self, level: int, params: dict, slots: list[dict]) -> Ladder:
        hard = hardness(self.args) == "hard"
        return build_ladder(self.checked_pool(level, params, slots), [ordinal(slot["filed"]) for slot in slots],
                            lambda record: ordinal(record["filed"]), self.args.radii, len(slots), self.args.max_context_size,
                            hard_types=HARD_TYPES if hard else None,
                            required_types=frozenset({"post_cutoff"}) if hard and level > 1 else None)

    def variant(self, level: int, params: dict, slots: list[dict], base: str, specification: dict, answer: dict,
                history: list[dict], ladder: Ladder, size: int, frozen: list) -> tuple[dict | None, str]:
        """The context of `size` on the ladder (anchor or fill), or None and the rejection reason."""
        gold_ids = [slot["evidence_id"] for slot in slots]
        chosen = ladder.chosen(size)
        rows = slots + [entry["record"] for entry in chosen]
        try:
            if ([row["evidence_id"] for row in resolve_slots(rows, level, params)] != gold_ids
                    or evaluate_contract(rows, specification) != set(gold_ids)):
                return None, "context_gold_mismatch"
        except CandidateRejected as error:
            return None, str(error)
        radius, kind = ladder.radius(size), ladder.variant(size)
        item = params["item"] if level < 3 else "+".join(params["items"])
        diagnostics = {
            "item": item, "variant": kind, "facets": self.facets(level, params), "hardness": hardness(self.args),
            "traps": sorted({entry["type"] for entry in chosen if entry["flips"] and entry["type"] in HARD_TYPES}),
            "distractor_types": {entry["record"]["evidence_id"]: entry["type"] for entry in chosen},
            "paired_gold": {entry["record"]["evidence_id"]: gold_ids[entry["slot"]] for entry in chosen},
            "flipping_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["flips"]),
            "post_cutoff_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["type"] == "post_cutoff"),
            "type_counts": dict(sorted(Counter(entry["type"] for entry in chosen).items())),
            "gold_slots": gold_ids, "source_history_count": len(history)}
        return make_example(
            example_id=f"{base}_{size}", base_id=base, domain=DOMAIN, difficulty=level, template_id=TEMPLATE_BY_LEVEL[level],
            entity_ciks=sorted({slot["cik"] for slot in slots}), question=question_text(level, params),
            cutoff=params["cutoff"] or self.data.data_end, context_size=size, gold_count=len(slots),
            gold_fraction=len(slots) / size, adjacency_radius_days=radius,
            evidence_list=stable_order([dict(row) for row in rows], lambda row: [base, size, row["evidence_id"]]),
            golden_evidence_ids=sorted(gold_ids), distractor_ids=sorted(entry["record"]["evidence_id"] for entry in chosen),
            parameters=frozen[0], golden_conditions=frozen[1], private_answer=frozen[2],
            snapshot_hash=self.data.snapshot, diagnostics=diagnostics), "accepted"

    def build_examples(self, level: int, params: dict, slots: list[dict], base: str, specification: dict, answer: dict,
                       history: list[dict], sink: ExampleSink | None = None,
                       target: StratumTarget | None = None) -> tuple[list[dict], list[dict]]:
        """v7 (args.context_sizes): one balanced context per fixed size, all or none. Legacy: anchors (one per
        distinct radius size), then, with a sink and target, the planned fills."""
        if is_v7(self.args):
            return self.v7_family(level, params, slots, base, specification, answer, history)
        ladder = self.ladder(level, params, slots)
        frozen = copy.deepcopy([params, specification, answer])  # one copy per family, shared by its variants
        family, neighborhoods = [], [dict(entry) for entry in ladder.neighborhoods]
        for outcome in neighborhoods:
            if outcome["reason"] == "pending":
                example, outcome["reason"] = self.variant(level, params, slots, base, specification, answer, history,
                                                          ladder, outcome["context_size"], frozen)
                if example is not None:
                    family.append(example)
        if sink is not None and target is not None:
            def build(size):
                return self.variant(level, params, slots, base, specification, answer, history, ladder, size, frozen)[0]
            fills = plan_fills(level=level, base_id=base, ladder=ladder, taken=[example["context_size"] for example in family],
                               facets=self.facets(level, params), sink=sink, target=target, args=self.args, build=build,
                               facet_universe=FACET_UNIVERSE)
            for example in fills:
                neighborhoods.append({"radius_days": example["adjacency_radius_days"],
                                      "context_size": example["context_size"], "reason": "accepted_fill"})
            family = sorted(family + fills, key=lambda example: example["context_size"])
        return family, neighborhoods

    def v7_candidate(self, level: int, attempt: int) -> FamilyCandidate:
        """Proposal `attempt` with gold resolved; build() makes its v7 family. Raises CandidateRejected."""
        params = self.proposal(level, attempt)
        history, slots, specification, answer = self.screen(level, params)
        template_id = TEMPLATE_BY_LEVEL[level]
        gold = sorted(slot["evidence_id"] for slot in slots)
        identity = {key: value for key, value in params.items() if key != "cutoff"}
        base = base_identifier(DOMAIN, self.data.snapshot, template_id, [identity, gold])
        return FamilyCandidate(params=params, base_id=base, effective=stable_hash([template_id, identity, gold]),
                               build=lambda: self.v7_family(level, params, slots, base, specification, answer, history))

    def generate(self, audit: AuditLog, sink: ExampleSink) -> None:
        if is_v7(self.args):  # oversample complete families, keep the best-balanced (see SELECTION_POLICY)
            self.stopping = generate_selected_families(args=self.args, audit=audit, sink=sink,
                                                       template_by_level=TEMPLATE_BY_LEVEL, propose=self.v7_candidate,
                                                       facets=self.facets, logger=LOG)
            return
        target, self.stopping = StratumTarget(self.args), {}
        for level in LEVELS:
            template_id, seen_effective = TEMPLATE_BY_LEVEL[level], set()
            tried = 0
            for attempt in range(self.args.max_candidates_per_level):
                if target.complete(sink, level) or target.stalled(sink, level, attempt):
                    break
                tried += 1
                if attempt and attempt % 10000 == 0:
                    LOG.info("L%d: %d candidates; %d examples; %d sizes below target", level, attempt,
                             sink.level_total(level), len(target.shortfalls(sink, level)))
                try:
                    params = self.proposal(level, attempt)
                    history, slots, specification, answer = self.screen(level, params)
                except CandidateRejected as error:
                    audit.count(level, template_id, str(error))
                    continue
                gold = sorted(slot["evidence_id"] for slot in slots)
                identity = {key: value for key, value in params.items() if key != "cutoff"}
                effective = stable_hash([template_id, identity, gold])
                if effective in seen_effective:
                    audit.count(level, template_id, "duplicate_effective_question")
                    continue
                seen_effective.add(effective)
                base = base_identifier(DOMAIN, self.data.snapshot, template_id, [identity, gold])
                family, neighborhoods = self.build_examples(level, params, slots, base, specification, answer, history,
                                                            sink=sink, target=target)
                if family:
                    sink.add_family(family)
                audit.outcome(level, template_id, attempt, neighborhoods, base_id=base)
            self.stopping[f"L{level}"] = target.report(sink, level, tried, LOG)
            LOG.info("L%d final: %d examples", level, sink.level_total(level))

    def verify_example(self, example: dict) -> None:
        """Rebuilds the base question's ladder once (cached by base_id) and requires the variant of this context size
        (anchor or fill, decided by the rules) to equal the example field for field; both gold implementations are
        re-run on every context. Which fills were emitted depends on run order; what each fill contains does not."""
        verify_common_example(example, SCHEMA)
        level, params = example["difficulty"], example["parameters"]
        require(example["template_id"] == TEMPLATE_BY_LEVEL[level], "Template mismatch")
        cache = getattr(self, "_verified", None)
        if is_v7(self.args):
            if cache is None or cache[0] != example["base_id"]:
                history, slots, specification, answer = self.screen(level, params)
                cache = self._verified = (example["base_id"], (params, slots, history,
                                          self.v7_ladder(level, params, slots, example["base_id"]),
                                          copy.deepcopy([params, specification, answer])), specification)
            params_, slots, history, ladder, frozen = cache[1]
            require(example["context_size"] in self.args.context_sizes, "Context size not in context_sizes")
            rebuilt, _ = self.v7_variant(level, params_, slots, example["base_id"], cache[2], history, ladder,
                                         example["context_size"], frozen)
            require(rebuilt is not None and rebuilt == example, "Example differs from its rule-defined rebuild")
            records = example["evidence_list"]
            require([item["evidence_id"] for item in resolve_slots(records, level, params)]
                    == example["diagnostics"]["gold_slots"]
                    and evaluate_contract(records, cache[2]) == set(example["golden_evidence_ids"]), "Context gold mismatch")
            return
        if cache is None or cache[0] != example["base_id"]:
            history, slots, specification, answer = self.screen(level, params)
            cache = self._verified = (example["base_id"], (level, params, slots, specification, answer, history,
                                      self.ladder(level, params, slots), copy.deepcopy([params, specification, answer])),
                                      specification)
        level_, params_, slots, specification, answer, history, ladder, frozen = cache[1]
        size = example["context_size"]
        require(ladder.min_size <= size <= ladder.max_size or size in ladder.anchors, "Context size not on the ladder")
        rebuilt, _ = self.variant(level_, params_, slots, example["base_id"], specification, answer, history, ladder,
                                  size, frozen)
        require(rebuilt is not None and rebuilt == example, "Example differs from its rule-defined rebuild")
        records = example["evidence_list"]
        require([item["evidence_id"] for item in resolve_slots(records, level, params)] == example["diagnostics"]["gold_slots"]
                and evaluate_contract(records, cache[2]) == set(example["golden_evidence_ids"]), "Context gold mismatch")

    def verify_all(self, examples: list[dict]) -> None:
        require(len({example["example_id"] for example in examples}) == len(examples), "Duplicate example IDs")
        families = FamilyChecker()
        for example in examples:
            self.verify_example(example)
            families.add(example, SCHEMA)
        families.verify()


POLICIES = {
    "proposal": "Proposal n of a level picks, by SHA-256 of (level, n), among units with the needed data: L1 a revised "
                "series and one of its filings; L2 an (item, fiscal year) with >= 2 companies, two companies and a cutoff "
                "filing day; L3 a company reporting both metrics of a METRIC_PAIRS pair in >= 2 fiscal years, the two "
                f"years (<= {MAX_FY_GAP} apart) and a cutoff filing day. No random numbers.",
    "cutoff": "Standard: L2/L3 cutoff is a filing day of the gold series on or after each series' first filing. Hard: "
              "a day strictly between two consecutive filings (different values) of one gold series and on no filing "
              "day of the question's series. L1 states no as-of date; its cutoff field is the snapshot's last filing date.",
    "hardness": "Hard: the first later version of a gold figure is in every L2/L3 context; every context holds an "
                "answer-flipping version, post_cutoff or period distractor; hard distractors rank first within each "
                "radius ring. --max-margin optionally keeps only close comparisons.",
    "distractors": "Each distractor pairs with one gold record and differs from it in one of company, metric family, "
                   "period or filing only; its value differs from its paired gold; other concepts of the gold metric family "
                   "are never distractors (L1 questions where one is reported in the same filing and period are rejected; "
                   "L2/L3 reject fiscal years with two annual concepts or periods); the context must resolve to the same "
                   "gold; at least one distractor per context changes the answer when swapped in for its paired gold.",
    "neighborhood": "Anchor: gold + every rule-defined distractor filed within radius days of a gold filing, for each "
                    "radius. Fill: a prefix of the same distance-ranked ladder (see config.fills.ladder_policy).",
    "fills": "Fills target strata below --target-per-size; per-family budget, size spacing and per-stratum facet caps "
             "keep them diverse (see config.fills.fill_policy); balanced subsets rank anchors first.",
    "deduplication": "Duplicate effective questions (same template, parameters except cutoff, and gold) are rejected.",
    "context_size": "Anchors larger than max_context_size are rejected (context_too_large); a fill may trim the ladder "
                    "to any size up to max_context_size.",
    "growth": "Growth = end / start - 1 on the latest versions; nonpositive start values and ties are rejected.",
    "v7_matrix": "Exactly questions_per_level base questions per level, each emitted at every context_sizes size; a "
                 "family is all-or-none; generation must fill the whole matrix before anything is published.",
    "v7_categories": "Each distractor has one category (see category_rules): stale, look_ahead, same_company, "
                     "same_item, random. Tier-0 legacy hard traps keep their types and are not capped; only the tier-1 "
                     "broad expansion is bounded (real eligible evidence only, at most max_context_size records per "
                     "category); one concept per "
                     "visible history (the gold concept on gold metrics of question companies). Background records may "
                     "equal the gold in value except stale/look_ahead, which never do.",
}
LIMITATIONS = [
    "Current snapshot, not point-in-time historical API availability.",
    "Changes may reflect splits, recasts or errors, not formal restatements.",
    "Fiscal years are identified by the calendar year of the period end date.",
    "Expense items grow 'faster' when numerically higher growth, not better performance.",
    "Anchor sizes follow the data; fills even out the size distribution but are trims of an anchor's ladder, so "
    "context variants of one base question are not independent.",
    "Which fills are emitted depends on generation order (live stratum counts); each fill's content does not.",
    "v7: the five context sizes of one base question nest, so they are not independent samples.",
]


# ---------------------------------------------------------------------------
# Self-tests
# ---------------------------------------------------------------------------
SELF_TEST_CONCEPTS = [("Revenues", "USD", 1000), ("NetIncomeLoss", "USD", 100), ("CostOfRevenue", "USD", 600),
                      ("SellingGeneralAndAdministrativeExpense", "USD", 200),
                      ("NetCashProvidedByUsedInOperatingActivities", "USD", 150), ("EarningsPerShareDiluted", "USD/shares", 1)]


def synthetic_records(companies=range(1, 7)) -> list[dict]:
    """Small deterministic Company Facts history: annual reports with prior-year comparatives, quarters, amendments."""
    rng, records = DeterministicStream("edgar-self-test-v5"), []
    for company in companies:
        cik, ticker = f"{company:010d}", f"T{company}"

        def emit(concept, unit, start, end, value, accession, form, filed):
            records.append(dict(cik=cik, ticker=ticker, entity_name=f"Company {company}", taxonomy="us-gaap",
                                concept=concept, label=concept, unit=unit, start=start, end=end, val=value,
                                accn=accession, form=form, filed=filed))

        for concept, unit, scale in SELF_TEST_CONCEPTS:
            values = {}
            for year in range(2014, 2024):
                values[year] = scale * (10 + year - 2014 + rng.choice([0, 1, 2]) + company)
                for quarter, (start, end) in enumerate([(f"{year}-01-01", f"{year}-03-31"), (f"{year}-04-01", f"{year}-06-30"),
                                                        (f"{year}-07-01", f"{year}-09-30")]):
                    filed = (date.fromisoformat(end) + timedelta(days=40)).isoformat()
                    emit(concept, unit, start, end, values[year] // 4 + rng.choice([0, 0, 1]) * scale,
                         f"{cik}-{year % 100:02d}-{100 + quarter:06d}", "10-Q", filed)
                accession, filed = f"{cik}-{(year + 1) % 100:02d}-{1:06d}", f"{year + 1}-02-{10 + company:02d}"
                for period_year in (year, year - 1):
                    if period_year in values:
                        revised = values[period_year] + (scale if rng.chance(0.4) and period_year < year else 0)
                        emit(concept, unit, f"{period_year}-01-01", f"{period_year}-12-31", revised, accession, "10-K", filed)
                if rng.chance(0.4):
                    emit(concept, unit, f"{year}-01-01", f"{year}-12-31", values[year] + 2 * scale,
                         f"{cik}-{(year + 1) % 100:02d}-{2:06d}", "10-K/A", f"{year + 1}-06-{10 + company:02d}")
    records.append({"taxonomy": "ifrs", "concept": "Revenues"})
    return records


def newest_in_context_shortcut(example: dict) -> bool:
    """True when 'the newest record of each gold series in the context' already is the gold (the cutoff is unused)."""
    rows = example["evidence_list"]
    for gold in (row for row in rows if row["evidence_id"] in example["golden_evidence_ids"]):
        same = [row for row in rows if series(row) == series(gold)]
        if max(same, key=lambda row: row["filed"])["evidence_id"] != gold["evidence_id"]:
            return False
    return True


def check_hard_rules(examples: list[dict], dataset: Dataset) -> None:
    filing_days = {row["filed"] for history in dataset.histories.values() for row in history}
    for example in examples:
        diagnostics = example["diagnostics"]
        require(diagnostics["hardness"] == "hard" and diagnostics["traps"], "Hard context without a flipping hard trap")
        if example["difficulty"] > 1:
            require(not newest_in_context_shortcut(example), "Hard L2/L3 context solvable without the cutoff")
            require(diagnostics["post_cutoff_ids"], "Hard L2/L3 context without a post-cutoff version")
            series_days = {row["filed"] for row in example["evidence_list"]
                           if row["cik"] in example["entity_ciks"]} & filing_days
            require(example["cutoff"] not in series_days, "Hard cutoff falls on a filing day")


def self_test_flip_validity() -> None:
    """Regression: a swap yielding "tie" or "undefined" (or from an invalid baseline) is never an answer flip."""
    def rows(*values):
        return [{"val": value} for value in values]
    l3 = rows(100, 200, 100, 150)  # growth 1.0 vs 0.5 -> side 0
    require(decision(3, l3) == 0, "flip fixture baseline")
    pair = lambda slots, record, candidates: Generator.pair_slot(None, 3, slots, record, candidates)
    require(pair(l3, {"val": 0}, [0]) == (0, False), "undefined (zero-base) swap must not flip")
    require(pair(l3, {"val": -5}, [2]) == (2, False), "undefined (negative-base) swap must not flip")
    require(pair(l3, {"val": 150}, [1]) == (1, False), "tie swap must not flip")
    require(pair(l3, {"val": 120}, [1]) == (1, True), "valid opposite swap must flip")
    invalid_base = rows(0, 200, 100, 150)
    require(decision(3, invalid_base) == "undefined", "invalid-base fixture")
    require(not answer_flips(3, "undefined", l3), "a swap away from an undefined baseline is not a flip")
    l2 = rows(10, 20)
    require(Generator.pair_slot(None, 2, l2, {"val": 20}, [0]) == (0, False), "L2 tie swap must not flip")
    require(Generator.pair_slot(None, 2, l2, {"val": 30}, [0]) == (0, True), "L2 opposite swap must flip")
    require(Generator.pair_slot(None, 1, rows(5), {"val": 6}, [0]) == (0, True), "L1 differing value flips")
    require(Generator.pair_slot(None, 1, rows(5), {"val": None}, [0]) == (0, False), "L1 invalid value must not flip")
    LOG.info("Flip-validity self-test passed")


def self_test() -> None:
    dataset = Dataset(synthetic_records(), 12)
    require(dataset.audit["outside_scope"] == 1 and dataset.revised and dataset.l2_units and dataset.l3_units,
            f"Self-test dataset lacks units: {dict(dataset.audit)}")
    require(fiscal_year("2020-01-01", "2020-12-31") == 2020 and fiscal_year("2020-01-01", "2020-03-31") is None,
            "Fiscal-year rule changed")
    base_args = dict(radii=[0, 14, 180, 380, 750], max_candidates_per_level=150, max_context_size=60,
                     entity_distractors=DEFAULT_ENTITY_DISTRACTORS, series_distractors=DEFAULT_SERIES_DISTRACTORS,
                     target_per_size=3, stall_attempts=0, filter_per_size=[3], filter_min_size=5, filter_max_size=50,
                     filter_size_step=1, max_fills_per_family=2, fill_spacing=3, max_per_facet=2)
    for mode, include_post in (("standard", False), ("standard", True), ("hard", True)):
        args = argparse.Namespace(**base_args, include_post_cutoff=include_post, hardness=mode, max_margin=0.0)
        generator = Generator(dataset, args)
        runs = []
        for _ in range(2):
            examples = []
            with tempfile.TemporaryDirectory() as directory:
                audit = AuditLog(Path(directory) / "audit.parquet")
                try:
                    generator.generate(audit, ExampleSink(SCHEMA, generator.verify_example, examples.append,
                                                          max_context_size=args.max_context_size))
                finally:
                    audit.close()
            runs.append(examples)
        require(stable_hash(runs[0]) == stable_hash(runs[1]), "Generation is not reproducible")
        examples = runs[0]
        by_level = Counter(example["difficulty"] for example in examples)
        require(all(by_level[level] for level in LEVELS), f"Self-test did not exercise every level: {dict(by_level)}")
        generator.verify_all(examples)
        type_mix = Counter(kind for example in examples for kind in example["diagnostics"]["distractor_types"].values())
        check_fill_rules(examples, args, FACET_UNIVERSE)
        require({"version", "period", "series", "entity"} <= set(type_mix), f"Distractor types not exercised: {dict(type_mix)}")
        require(include_post == bool(type_mix["post_cutoff"]), "Post-cutoff flag not respected")
        if mode == "hard":
            check_hard_rules(examples, dataset)
        for example in examples:
            # concept is hidden from retrieval methods, so item must identify the series inside every context.
            concepts = defaultdict(set)
            for row in example["evidence_list"]:
                concepts[(row["cik"], row["item"], row["unit"], row["start"], row["end"])].add(row["concept"])
            require(all(len(found) == 1 for found in concepts.values()), "A context needs concept to tell series apart")
            require("concept" not in retriever_payload(example, SCHEMA)["evidence_list"][0], "concept visible to retrievers")
            require(example["gold_count"] == {1: 1, 2: 2, 3: 4}[example["difficulty"]], "Gold count changed")
            require(example["diagnostics"]["flipping_ids"], "Context without an answer-flipping distractor")
            for row in example["evidence_list"]:  # no other concept of a gold metric family in any context
                if row["evidence_id"] not in example["golden_evidence_ids"]:
                    require(example["diagnostics"]["distractor_types"][row["evidence_id"]] in
                            {"version", "post_cutoff", "period", "series", "entity"}, "Untyped distractor")
        tampered = dict(examples[0], golden_evidence_ids=examples[0]["golden_evidence_ids"][:-1] or ["e_x"])
        try:
            generator.verify_example(tampered)
        except (PipelineError, CandidateRejected):
            pass
        else:
            raise PipelineError("Tampered gold was not detected")
    self_test_filter(LOG)
    self_test_flip_validity()
    self_test_v7()
    LOG.info("EDGAR generator self-test passed: %d examples across levels %s; distractor types %s", len(examples),
             dict(sorted(by_level.items())), dict(sorted(type_mix.items())))


V7_TEST_SIZES = [10, 50, 100, 500, 1000]
ALT_REVENUE = "SalesRevenueNet"  # another us-gaap concept of item revenue (hidden from retrievers)


def v7_args(**overrides) -> argparse.Namespace:
    values = dict(radii=[0, 14, 180, 380, 750], max_candidates_per_level=600, max_context_size=1000,
                  entity_distractors=DEFAULT_ENTITY_DISTRACTORS, series_distractors=DEFAULT_SERIES_DISTRACTORS,
                  include_post_cutoff=True, hardness="hard", max_margin=0.0, target_per_size=0, stall_attempts=0,
                  filter_per_size=[3], filter_min_size=5, filter_max_size=50, filter_size_step=1,
                  max_fills_per_family=0, fill_spacing=0, max_per_facet=0, context_sizes=list(V7_TEST_SIZES),
                  questions_per_level=2, selection_pool_factor=2, selection_max_per_entity=1)
    values.update(overrides)
    return argparse.Namespace(**values)


def v7_synthetic_records() -> list[dict]:
    """Test-only: the legacy fixture, copies for unrelated companies 7-10 (capacity for 1000-record contexts), and
    company 3's quarterly revenue under a second concept with two versions each (so that concept is canonical there)."""
    records = synthetic_records() + synthetic_records(range(7, 11))
    alternates = []
    for row in records:
        if row.get("cik") == f"{3:010d}" and row.get("concept") == "Revenues" and row["form"] == "10-Q":
            for offset, (form, bump) in enumerate((("10-Q", 7), ("10-Q/A", 9))):
                filed = (date.fromisoformat(row["filed"]) + timedelta(days=30 * offset)).isoformat()
                alternates.append(dict(row, concept=ALT_REVENUE, label=ALT_REVENUE, val=row["val"] + bump, form=form,
                                       accn=row["accn"][:-6] + f"{900 + offset:06d}", filed=filed))
    return records + alternates


def audit_categories(example: dict) -> None:
    """Independent re-statement of CATEGORY_RULES over one example (never calls Generator.classify)."""
    level, params = example["difficulty"], example["parameters"]
    by_id = {row["evidence_id"]: row for row in example["evidence_list"]}
    gold = [by_id[identifier] for identifier in example["diagnostics"]["gold_slots"]]
    gold_keys = {visible_key(slot): slot for slot in gold}
    gold_metrics = {(slot["cik"], slot["item"]): slot["concept"] for slot in gold}
    years = set() if level == 1 else ({params["fy"]} if level == 2 else {params["fy_start"], params["fy_end"]})
    concepts = defaultdict(set)
    for row in example["evidence_list"]:
        concepts[visible_key(row)].add(row["concept"])
    require(all(len(found) == 1 for found in concepts.values()), "Concept needed to tell two records apart")
    categories = example["diagnostics"]["distractor_categories"]
    require(set(categories) == set(example["distractor_ids"]), "Category map does not cover the distractors")
    for identifier, category in categories.items():
        row = by_id[identifier]
        if (row["cik"], row["item"]) in gold_metrics:
            require(row["concept"] == gold_metrics[(row["cik"], row["item"])], "Alternate concept of a gold metric")
            require(visible_key(row) in gold_keys or fiscal_year(row["start"], row["end"]) not in years,
                    "Second annual period in a queried fiscal year")
        if visible_key(row) in gold_keys:
            slot = gold_keys[visible_key(row)]
            require(number(row) != number(slot) and row["filed"] != slot["filed"], "Equal or same-day version")
            if level == 1:
                expected = "stale" if row["filed"] < slot["filed"] else "look_ahead"
            else:
                expected = ("stale" if row["filed"] < slot["filed"] else
                            "look_ahead" if row["filed"] > params["cutoff"] else None)
            require(category == expected, f"Wrong temporal category {category}")
        elif row["cik"] in {slot["cik"] for slot in gold}:
            require(category == "same_company", "Wrong same_company category")
        elif row["item"] in {slot["item"] for slot in gold}:
            require(category == "same_item", "Wrong same_item category")
        else:
            require(category == "random", "Wrong random category")
    require(example["diagnostics"]["post_cutoff_ids"] == sorted(row["evidence_id"] for row in example["evidence_list"]
                                                                if row["filed"] > example["cutoff"]),
            "post_cutoff_ids incomplete")


def expect_failure(action, label: str) -> None:
    try:
        action()
    except (PipelineError, CandidateRejected):
        return
    raise PipelineError(f"{label} was not detected")


def run_v7_generation(generator: "Generator", args) -> list[dict]:
    examples = []
    with tempfile.TemporaryDirectory() as directory:
        audit = AuditLog(Path(directory) / "audit.parquet")
        try:
            generator.generate(audit, ExampleSink(SCHEMA, generator.verify_example, examples.append,
                                                  max_context_size=args.max_context_size))
        finally:
            audit.close()
    return examples


def self_test_v7() -> None:
    dataset = Dataset(v7_synthetic_records(), 12)
    generator = Generator(dataset, v7_args())
    cik3, cik4, cik5 = (f"{company:010d}" for company in (3, 4, 5))

    def history(cik, concept, start, end):
        return dataset.histories[(cik, "us-gaap", concept, "USD", start, end)]

    # 1. Classification rules on a hand-made L2 question (revenue, FY2020, companies 3 and 4).
    gold3, gold4 = (history(cik, "Revenues", "2020-01-01", "2020-12-31")[-1] for cik in (cik3, cik4))
    cutoff = (date.fromisoformat(max(gold3["filed"], gold4["filed"])) + timedelta(days=1)).isoformat()
    params = {"item": "revenue", "fy": 2020, "ciks": [cik3, cik4], "cutoff": cutoff}
    slots = [gold3, gold4]

    def make(base, **changes):
        row = dict(base, **changes)
        row.pop("evidence_id")
        return dict(row, evidence_id="e_" + stable_hash(row)[:12])

    def category(record, question=params, gold=slots, level=2):
        found = generator.classify(level, question, gold, record)
        return found and found[0]

    earlier = make(gold3, val=gold3["val"] + 5, filed="2020-03-01", accn=f"{cik3}-20-777777")
    cases = [(earlier, "stale"),
             (make(gold3, val=gold3["val"], filed="2020-03-01", accn=f"{cik3}-20-777778"), None),     # equal value
             (make(gold3, val=gold3["val"] + 5, filed="2030-01-01", accn=f"{cik3}-30-777779"), "look_ahead"),
             (make(gold3, val=gold3["val"] + 5, accn=f"{cik3}-21-777780"), None),                     # same-day version
             (make(gold3, concept=ALT_REVENUE, val=gold3["val"] + 3), None),                           # same-day alt concept
             (make(gold3, concept=ALT_REVENUE, val=gold3["val"] + 3, filed="2020-03-01"), None),      # earlier alt concept
             (make(gold3, start="2019-12-29", end="2020-12-26"), None),                                # 2nd FY2020 period
             (history(cik3, "Revenues", "2019-01-01", "2019-12-31")[-1], "same_company"),
             (history(cik3, "Revenues", "2020-01-01", "2020-03-31")[-1], "same_company"),             # gold concept wins
             (history(cik3, ALT_REVENUE, "2020-01-01", "2020-03-31")[-1], None),                      # alternate concept
             (history(cik3, "NetIncomeLoss", "2020-01-01", "2020-12-31")[-1], "same_company"),
             (history(cik5, "Revenues", "2020-01-01", "2020-12-31")[-1], "same_item"),
             (history(cik5, "NetIncomeLoss", "2020-01-01", "2020-12-31")[-1], "random")]
    for record, expected in cases:
        require(category(record) == expected, f"EDGAR rule: {record['concept']} {record['start']} -> "
                                              f"{category(record)} != {expected}")
    require(generator.classify(2, params, slots, cases[2][0])[1] == "post_cutoff", "Look-ahead type")
    # L1 (no cutoff): versions before / after the named filing; same-day versions and alternate concepts excluded.
    one = {"series": list(series(gold3)), "item": "revenue", "accession": gold3["accn"], "cutoff": None}
    for record, expected in [(earlier, "stale"),
                             (make(gold3, val=gold3["val"] + 5, filed="2030-01-01", accn=f"{cik3}-30-777781"), "look_ahead"),
                             (make(gold3, val=gold3["val"] + 5, accn=f"{cik3}-21-777782"), None),
                             (make(gold3, concept=ALT_REVENUE, val=gold3["val"] + 3, filed="2030-01-01"), None),
                             (make(gold3, start="2019-12-29", end="2020-12-26"), "same_company")]:
        require(category(record, one, [gold3], 1) == expected, f"EDGAR L1 rule: {category(record, one, [gold3], 1)}"
                                                              f" != {expected}")
    require(generator.classify(1, one, [gold3], earlier)[1] == "version", "L1 stale type")
    # Without company 3 in the question its quarterly revenue shows the canonical concept (two versions) only.
    gold5 = history(cik5, "Revenues", "2020-01-01", "2020-12-31")[-1]
    other = {"item": "revenue", "fy": 2020, "ciks": [cik4, cik5], "cutoff": cutoff}
    require(dataset.canonical_concepts()[(cik3, "revenue", "USD", "2020-01-01", "2020-03-31")] == ALT_REVENUE,
            "Canonical concept rule changed")
    require(category(history(cik3, ALT_REVENUE, "2020-01-01", "2020-03-31")[-1], other, [gold4, gold5]) == "same_item"
            and category(history(cik3, "Revenues", "2020-01-01", "2020-03-31")[-1], other, [gold4, gold5]) is None,
            "Canonical concept not enforced")
    require(set(CATEGORY_RULES) == set(distractor_categories(DOMAIN)), "Category rules out of sync")

    # 2. Synthetic matrix: 10/50/100/500/1000 x 2 questions per level, twice (determinism).
    args = v7_args()
    generator = Generator(dataset, args)
    runs = [run_v7_generation(generator, args) for _ in range(2)]
    require(stable_hash(runs[0]) == stable_hash(runs[1]), "v7 generation is not reproducible")
    examples = runs[0]
    require_complete_generation(level_stopping(generator.stopping), args)
    families = defaultdict(list)
    for example in examples:
        families[(example["difficulty"], example["base_id"])].append(example["context_size"])
    for level in LEVELS:
        sizes = [found for (difficulty, _), found in families.items() if difficulty == level]
        require(len(sizes) == args.questions_per_level and all(sorted(found) == V7_TEST_SIZES for found in sizes),
                f"L{level} matrix incomplete")
    generator.verify_all(examples)
    category_mix = Counter()
    for example in examples:
        audit_categories(example)
        diagnostics = example["diagnostics"]
        category_mix.update(diagnostics["distractor_categories"].values())
        require(diagnostics["traps"] and diagnostics["flipping_ids"], "v7 context without an answer-flipping hard trap")
        require(REQUIRED_TRAPS.get(example["difficulty"], frozenset()) <= set(diagnostics["distractor_types"].values()),
                "v7 context without its required legacy trap")
        require(not any(diagnostics["distractor_categories"][identifier] == "random"
                        for identifier in diagnostics["paired_gold"]), "Random distractor paired with a gold")
        require(not set(diagnostics["flipping_ids"]) - set(diagnostics["paired_gold"]), "Unpaired flip")
        if example["difficulty"] > 1:
            require(not newest_in_context_shortcut(example), "Hard L2/L3 context solvable without the cutoff")
        payload = retriever_payload(example, SCHEMA)
        require(set(payload) == {"question", "evidence_list"} and "concept" not in payload["evidence_list"][0]
                and not any(name in row for row in payload["evidence_list"] for name in ("category", "type", "tier")),
                "Hidden labels visible to retrievers")
        if example["context_size"] == 1000:
            capacity = diagnostics["balance"]["capacity"]
            require({name for name, count in capacity.items() if count} == set(diagnostics["category_counts"]),
                    "Largest context misses a category that has capacity")
    require(set(category_mix) == set(distractor_categories(DOMAIN)), f"Categories not exercised: {dict(category_mix)}")

    # 3. Corruption: a relabelled category, a moved typed ID and a changed type map are all rejected.
    sample = next(example for example in examples if example["context_size"] == 100)
    identifier, current = next(iter(sample["diagnostics"]["distractor_categories"].items()))
    other_category = next(name for name in distractor_categories(DOMAIN) if name != current)
    corrupted = copy.deepcopy(sample)
    corrupted["diagnostics"]["distractor_categories"][identifier] = other_category
    expect_failure(lambda: generator.verify_example(corrupted), "Corrupted category map")
    corrupted = copy.deepcopy(sample)
    source, target = f"{current}_distractor_ids", f"{other_category}_distractor_ids"
    corrupted[source] = [value for value in corrupted[source] if value != identifier]
    corrupted[target] = sorted(corrupted[target] + [identifier])
    expect_failure(lambda: generator.verify_example(corrupted), "Corrupted typed ID list")
    corrupted = copy.deepcopy(sample)
    corrupted["diagnostics"]["distractor_types"][identifier] = "random"
    expect_failure(lambda: generator.verify_example(corrupted), "Corrupted type map")

    # 4. Missing capacity: three companies (< 1000 records) yield no family and block publishing.
    small_args = v7_args(max_candidates_per_level=60, questions_per_level=1)
    small = Generator(Dataset(synthetic_records(range(1, 4)), 12), small_args)
    require(not run_v7_generation(small, small_args), "A family without capacity for its largest context was emitted")
    expect_failure(lambda: require_complete_generation(level_stopping(small.stopping), small_args), "Incomplete matrix")
    LOG.info("EDGAR v7 self-test passed: %d examples, categories %s", len(examples), dict(sorted(category_mix.items())))


class Summary:
    """Streaming metadata: item mix and per-level diversity (distinct companies and base questions)."""

    def __init__(self):
        self.items = Counter()
        self.levels = {level: {"examples": 0, "base_questions": set(), "companies": set()} for level in LEVELS}

    def observe(self, example: dict) -> None:
        self.items[example["diagnostics"]["item"]] += 1
        report = self.levels[example["difficulty"]]
        report["examples"] += 1
        report["base_questions"].add(example["base_id"])
        report["companies"].update(example["entity_ciks"])

    def metadata(self) -> dict:
        return {"item_mix": dict(sorted(self.items.items())),
                "diversity": {f"L{level}": {key: value if isinstance(value, int) else len(value) for key, value in report.items()}
                              for level, report in self.levels.items()}}


def matrix_summary(sink: ExampleSink, args) -> dict:
    """Complete difficulty x context-size matrix of example counts (v7)."""
    return {f"L{level}": {str(size): sink.counts.get((level, size), 0) for size in args.context_sizes} for level in LEVELS}


def output_plan(args) -> tuple[Path, Path, list[Path], list[Path]]:
    """(input, output, balanced subsets, every path the run writes); sidecars must not collide with each other or the
    input."""
    source_path, output = args.input.resolve(), args.output.resolve()
    subsets = filtered_paths(output, args)
    protected = [output, audit_path_for(output), metadata_path_for(output)] + list(subsets) + \
        [metadata_path_for(path) for path in subsets]
    require(len(set(protected)) == len(protected), "Output, sidecar and subset paths must all differ")
    require(source_path not in protected, "Input and outputs must differ")
    return source_path, output, list(subsets), protected


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_generator_arguments(parser, input_default=DEFAULT_PATHS["edgar_facts"],
                            output_default=DEFAULT_PATHS["edgar_benchmark"], max_candidates=200000)
    parser.add_argument("--include-post-cutoff", action="store_true",
                        help="Legacy contexts only: add each L2/L3 gold figure's first version after the cutoff as a "
                             "distractor. v7 always includes eligible future (post-cutoff) distractors, regardless "
                             "of this flag or --hardness")
    parser.add_argument("--entity-distractors", type=int, default=DEFAULT_ENTITY_DISTRACTORS,
                        help="Other companies used for the tier-0 rule-defined L1/L2 entity traps; v7 background "
                             "distractors are not limited by it")
    parser.add_argument("--series-distractors", type=int, default=DEFAULT_SERIES_DISTRACTORS,
                        help="Other metrics used for the tier-0 rule-defined series traps; v7 background distractors "
                             "are not limited by it")
    parser.add_argument("--skip-preflight", action="store_true",
                        help="Skip the ~2-minute rule self-test that runs before generation")
    if parser.get_default("context_sizes"):  # v7: contexts up to 1000 records
        parser.set_defaults(max_context_size=DEFAULT_MAX_CONTEXT_SIZE_V7)
    args = parser.parse_args()
    setup_logging(args.log_level)
    if args.self_test:
        self_test()
        return 0
    # Validate arguments and output paths first, so a bad invocation fails before the ~2-minute preflight.
    validate_generator_args(parser, args)
    if args.entity_distractors < 0 or args.series_distractors < 0:
        parser.error("--entity-distractors and --series-distractors must be nonnegative")
    check_parquet_support()
    source_path, output, subsets, protected = output_plan(args)
    for path in protected:
        check_output(path, args.overwrite)
    if args.skip_preflight:
        LOG.warning("Preflight self-test skipped (--skip-preflight)")
    else:
        with quiet(LOG):  # preflight: rule checks are cheap insurance before an hours-long generation
            self_test()
        LOG.info("Preflight self-test passed")
    with exclusive_lock(output):
        for path in protected:  # re-checked under the lock
            check_output(path, args.overwrite)
        with open_raw_input(source_path, "edgar_facts", args.allow_partial, LOG) as reader:
            dataset = Dataset(reader, args.id_width)
            source = reference(reader)
        LOG.info("Prepared %d eligible observations in %d series (%d revised; %d L2 units; %d L3 units)",
                 dataset.audit["eligible_records"], dataset.audit["eligible_series"], dataset.audit["revised_series"],
                 dataset.audit["l2_units"], dataset.audit["l3_units"])
        generator = Generator(dataset, args)
        audit = AuditLog(audit_path_for(output))
        writer = ParquetSpoolWriter(output, BENCHMARK_CODEC)
        try:
            summary = Summary()
            sink = ExampleSink(SCHEMA, generator.verify_example, writer.add, summary.observe,
                               max_context_size=args.max_context_size)
            generator.generate(audit, sink)
            require(sink.total, "No valid questions generated")
            if is_v7(args):  # no silent partial artifact: every level x size cell must be full before publishing
                require_complete_generation(level_stopping(generator.stopping), args)
            config = generator_config(args, templates=TEMPLATES, metric_pairs=[list(pair) for pair in METRIC_PAIRS],
                                      context_sizes=list(getattr(args, "context_sizes", None) or []),
                                      questions_per_level=getattr(args, "questions_per_level", None),
                                      include_post_cutoff=True if is_v7(args) else args.include_post_cutoff,
                                      entity_distractors=args.entity_distractors,
                                      series_distractors=args.series_distractors, preamble=PREAMBLE)
            metadata = benchmark_metadata(domain=DOMAIN, script=__file__, generator_version=GENERATOR_VERSION, config=config,
                                          sink=sink, source=source, source_audit=dict(dataset.audit),
                                          snapshot_hash=dataset.snapshot, output=output, limitations=LIMITATIONS,
                                          policies=POLICIES)
            metadata.update(summary.metadata())
            metadata["stopping"] = generator.stopping
            if is_v7(args):
                metadata["matrix"] = matrix_summary(sink, args)
                metadata["category_rules"] = CATEGORY_RULES
            code = publish_benchmark(output=output, audit=audit, examples=writer, metadata=metadata,
                                     check=lambda example: verify_common_example(example, SCHEMA, args.max_context_size),
                                     logger=LOG)
        finally:
            writer.close()
            audit.close()
        # The full benchmark is published first; each balanced subset is filtered from that file.
        filter_all(source=output, args=args, script=__file__, logger=LOG)
        return code


if __name__ == "__main__":
    run_main(main, LOG)
