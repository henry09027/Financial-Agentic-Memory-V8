# Question Design v7: Fixed Context Sizes and Typed Distractors

December 14, 2026. Supersedes the v6 context-generation and distractor-allocation rules.

## 1. Objective and experiment matrix

Each question asks a method to return only the evidence IDs needed to answer it. The answer label is `golden_evidence_ids`; exact set match is the primary metric. `private_answer` stores a deterministic numeric/comparison answer for generation and verification, not an answer to expose to retrieval methods. No LLM is used to generate questions, assign categories, or choose gold.

| Domain | Difficulty levels | Context sizes N | Records per level and N | Total records |
| --- | --- | --- | --- | --- |
| Broker | L1, L2, L3 | 10, 50, 100, 500, 1000 | 50 | 750 |
| EDGAR | L1, L2, L3 | 10, 50, 100, 500, 1000 | 50 | 750 |
| Total | | | | **1500** |

N counts **all evidence, including gold**. The number of distractors is N - 1 at L1, N - 2 at L2, and N - 4 at L3.

Use a paired design: select 50 distinct base questions per difficulty and domain, and emit each at all five sizes. That is 150 base questions per domain, 300 across domains, and 1500 question-context-answer records. The five variants share the question, gold and private answer. Their evidence sets nest, but the displayed evidence is deterministically shuffled separately at each size. They are not 1500 independent questions; group statistical comparisons and any train/test split by `base_id`.

A family is accepted only when **every requested size** passes validation. The generator stops after exactly 50 complete families at each level. If source capacity, candidate limits or stalling prevent completion, it fails without publishing a new benchmark rather than silently returning fewer records. Category shortages do not reject a family if enough safe evidence remains overall.

## 2. Unchanged three difficulty levels

| Level | Shape | Gold count | Broker | EDGAR |
| --- | --- | --- | --- | --- |
| L1 | 1 entity, 1 series, 1 date | 1 | One firm's dated report on one ticker | One figure in one specified filing |
| L2 | 2 entities, 1 series, latest as of a cutoff | 2 | One firm's latest report on each of two tickers | Latest annual figure for each of two companies |
| L3 | 1 entity, 2 series, 2 endpoints | 4 | First and last in-window reports from two firms | Latest versions of two metrics in two fiscal years |

Dates are inclusive. Proposals and tie-breaking are deterministic SHA-256 choices. Full-source gold resolution happens before context construction. Independent procedural and structured-contract resolvers must agree on the full relevant source history and again on every final context.

### Broker preamble

```text
Rules: Each record is one analyst price-target report with a date, ticker, firm, current target and prior target. A report's revision is 100 × (current target − prior target) / prior target. "As of" a date means reports dated on or before that date. A firm's "latest" report is its report with the most recent date. Return only the IDs of the records needed to answer; do not compute the answer.
```

### Broker templates and gold

**L1**

```text
What price target did {firm} set for {ticker} in its report dated {report_date}, and did it raise, cut or maintain its prior target? Return the ID of the 1 report needed.
```

Pick one report by hash. Gold matches ticker, firm and report date. Reject ambiguous same-day reports and normalized firm-name aliases on the requested ticker. Preserve positive current/prior target source filtering.

**L2**

```text
As of {cutoff}, take {firm}'s latest report on {ticker_a} and its latest report on {ticker_b}. In which of the two reports did {firm} revise its target by the larger percentage? Return the IDs of the 2 reports needed.
```

Pick a firm covering at least two companies and two tickers with different CIKs. Gold is the firm's latest report on each ticker on or before cutoff. Reject same-day ambiguity and equal revisions. In hard mode the cutoff is not a report day of that firm on any ticker.

**L3**

```text
Between {window_start} and {window_end}, which firm turned more bullish on {ticker}: {firm_1} or {firm_2}? Measure each firm's change as the percentage change in its current target from its first report in that period to its last. Return the IDs of the 4 reports needed.
```

Choose a ticker and two firms with at least two distinct report dates within a hash-selected 30, 90, 180 or 365-day window. Gold is each firm's first and last in-window report. A smaller decline counts as more bullish. Reject ties and, when the split archive is available, windows spanning a stock split. In hard mode shift the anchor date by 1-30 days to create the window end and reject window edges on report dates.

### EDGAR preamble

```text
Rules: Each record is one value of one financial metric, for one company and one period, as reported in one SEC filing (10-K, 10-K/A, 10-Q or 10-Q/A). The same period can be reported in several filings with different values; each is a version. A "fiscal year ending in YYYY" is a period of 350 to 378 days whose end date falls in calendar year YYYY. "As of" a date means filings filed on or before that date. The "latest version" of a figure is the record for that exact company, metric, unit and period with the most recent filed date as of the cutoff. Return only the IDs of the records needed to answer; do not compute the answer.
```

Metric names in questions are `item` names with underscores replaced by spaces.

### EDGAR templates and gold

**L1**

```text
In the {form} filed on {filed} (accession {accn}), what {metric} did {company} report for the period {period_start} to {period_end}? Return the ID of the 1 record needed.
```

Choose a company/concept/unit/period history with at least two distinct values, then a filing. Gold is that figure in the specified accession. Reject hidden alternative-concept ambiguity in the requested filing and period.

**L2**

```text
As of {cutoff}, using the latest version of each figure, which reported the higher {metric} for its fiscal year ending in {fy}: {company_a} or {company_b}? Return the IDs of the 2 records needed.
```

Choose a metric/year with at least two companies having exactly one eligible annual series. Gold is each company's latest version as of cutoff. Reject equal values and ambiguous annual concepts or periods. In hard mode choose a non-filing day strictly between consecutive differently valued versions of a gold history, on no filing day of either history.

**L3**

```text
As of {cutoff}, using the latest version of each figure, did {company}'s {metric_1} grow faster or slower than its {metric_2} from its fiscal year ending in {fy_start} to its fiscal year ending in {fy_end}? Return the IDs of the 4 records needed.
```

Choose a company and metric pair reported in two fiscal years at most three years apart. Gold comprises both metrics in both years, latest as of cutoff. Reject nonpositive start values, ambiguous annual series and equal growth. The hard cutoff rule is the same as L2.

Metric pairs: revenue/cost of revenue; revenue/SG&A; revenue/R&D; revenue/operating income; revenue/net income; net income/operating cash flow; operating cash flow/capital expenditure; gross profit/SG&A.

## 3. Output schema and evaluation categories

Benchmark schema: `fam-benchmark-v4`. Each record includes:

```text
evidence_list
golden_evidence_ids
stale_distractor_ids
look_ahead_distractor_ids
same_company_distractor_ids
same_broker_distractor_ids
same_item_distractor_ids
random_distractor_ids
```

There are five active distractor categories per domain. For a common Parquet schema, both broker/item columns exist: `same_item_distractor_ids` is empty in broker, and `same_broker_distractor_ids` is empty in EDGAR. Retain `distractor_ids` only as the backward-compatible sorted union of the five active lists. It is not an additional category.

Gold and the five active lists are sorted, unique, pairwise disjoint, and cover every evidence ID exactly once. The inactive list must be empty. Category labels and all generation diagnostics stay outside the visible evidence rows.

Classification is relative to the question, not a global property of a record. Apply exclusion checks first, then the following ordered rules.

### Broker categories

| Category | Membership |
| --- | --- |
| stale | Same requested ticker and firm: before the requested report at L1; before the selected latest gold report at L2; before the window start at L3. |
| look_ahead | Same requested ticker and firm: after the requested report at L1; after cutoff at L2; after window end at L3. |
| same_company | A requested ticker's record from another firm; also a requested firm's non-endpoint in-window report at L3. |
| same_broker | Another company (different CIK), with a firm whose normalized name matches a requested firm. |
| random | Another company and a firm outside the requested normalized firm set. |

L3 interior reports are not stale: they are valid in-window observations but are not the requested first/last endpoints. Their diagnostic subtype remains `date_inside`. Exclude alternative share-class tickers of the requested companies, aliases of the requested firms on requested tickers, and same-day alternatives to gold. Temporal candidates whose answer-relevant value equals their paired gold are excluded.

### EDGAR categories

An exact visible history key is `(cik, item, unit, start, end)`; a temporal candidate must also have the gold's stored `concept`.

| Category | Membership |
| --- | --- |
| stale | Another version of an exact gold history, filed before the gold's filed date. Applies to L1 and the selected latest versions at L2/L3. |
| look_ahead | Another version of an exact gold history, filed after the requested filing at L1, or after cutoff at L2/L3. |
| same_company | A requested company's different metric or different period, after temporal and ambiguity exclusions. |
| same_item | Another company's record of a requested metric family (`item`). |
| random | Another company's record of a metric outside the requested metric set. |

Same-item background may have a different year or period; narrow same-period candidates rank ahead through tier 0. Exclude same-day alternatives and equal-valued versions of gold histories. A different fiscal period is not called stale just because it is old.

For question-company gold metrics, protect gold concepts and exclude competing annual periods for requested fiscal years. For other histories, choose one concept deterministically (most available versions, then concept name). The full context must have exactly one concept per visible history key. This preserves interpretation when `concept` is hidden from a method.

### Future background versus look-ahead

A future report from an unrelated company is `random`, not `look_ahead`. Similarly a future different-metric record can be `same_company`. The exclusive `look_ahead` category measures confusion about the time boundary of a requested series, rather than every future-dated observation.

`diagnostics.post_cutoff_ids` separately lists **all** context IDs after an explicit as-of cutoff, across categories. These diagnostic labels may overlap the exclusive category lists; the lists themselves never overlap. L1 has no as-of cutoff and uses its requested report/filing date for temporal classification. Broker L3 uses the question window. The stored `cutoff` for L1/broker L3 is only the snapshot end date.

## 4. Systematic balancing and shortages

### Candidate supply

1. **Tier 0, close traps:** retain the original checked v6 pools: date/version, period, series, entity, post-cutoff and window-boundary candidates. Existing entity/series caps bound these narrow searches. These candidates retain pairing and answer-flip checks.
2. **Tier 1, broader genuine evidence:** search the eligible snapshot through company/ticker, broker/metric and global indexes. Remove the old maximum-radius constraint and broaden beyond the narrow entity/series caps. Scan in deterministic per-question rotations, retaining additional candidates until each category reaches `max_context_size` or its supply is exhausted. Broad source indexes are built once. Tier 0 is retained even if it already exceeds that cap; the cap bounds the broad expansion, not total source-memory use.
3. **No invented capacity:** never fabricate evidence, repeat IDs, pad by copying records, or relabel background as temporal evidence. Random evidence is real unrelated background selected deterministically, not synthetic noise. Numeric equality is allowed for unrelated background; genuine temporal candidates must differ in the relevant value.
4. **Gold safety:** every emitted context must independently resolve to exactly the original gold. Random records have no fabricated paired-gold link. Other broad candidates have a pairing only where their identity/metric relationship supports it.

The v6 requirement that *every* distractor differ in exactly one field is intentionally replaced. It remains the motivation for close traps, but would prevent honest 500/1000-record contexts. Broader distractors can differ in multiple fields, with that weaker relevance recorded through their category and tier.

### One deterministic category-balanced ladder per family

Let D = N - gold_count.

1. Reserve the nearest valid answer-flipping distractor. In hard mode it must have a date/version/period subtype, not merely another company or metric.
2. Reserve a required boundary trap if not already covered: post-cutoff for broker L2 and EDGAR L2/L3, or outside-window for broker L3. Reservation counts against that category's quota, not in addition to D.
3. Repeatedly take one candidate from the nonempty category with the **lowest selected count**. Break ties by a hash of base-question ID and category. This max-min allocation targets D/5 for each category, with integer remainders distributed deterministically rather than always favoring the first named category.
4. Within each non-random category, sort by tier, nearest gold-date gap, then evidence ID. Random candidates use a base-question-specific hash order. Required traps take precedence over this ordering.
5. When a category runs out, freeze its count and continue balancing the remaining categories. Thus shortages redistribute to all categories with capacity, not automatically all to random.
6. Take the first D ladder entries for each requested N. This preserves nesting while keeping every smaller context's required traps. Shuffle the visible gold-plus-distractor list by a stable hash so labels cannot be inferred from a fixed gold-first or category-block order.

When all five categories have sufficient capacity, counts differ by at most one (subject to mandatory reservations). For N=1000 at L3, D=996: ideal counts are 200,199,199,199,199. If two temporal categories provide only 3 and 2 records, use those genuine 5 and divide the remaining 991 approximately evenly among same-company, same-broker/item, and random. Do not report the resulting mix as 20% each.

### Family selection for balance

Per-context balancing cannot add stale or look-ahead records that a gold series does not have, so balance also depends on *which* base questions are kept. With `--selection-pool-factor K` (default 10) each level collects up to 50 × K complete families (ending earlier at the candidate cap or stall limit), scores each by its mean category shortage (over its five sizes, the sum of `max(0, ideal − actual)` divided by the distractor count), and keeps the 50 lowest-scoring families, ties broken by a hash of `base_id`. A first pass admits a family only while each of its companies/tickers/firms is used fewer than `--selection-max-per-entity` times (default 3); a second pass fills any remaining places without that cap. Kept families are rebuilt from their proposal number, verified, and emitted in candidate order; collected but unkept families are logged in the audit as `not_selected_for_balance`. `K = 1` reproduces the earlier first-50 behaviour exactly. Selection biases the sample toward questions with long gold-series histories; `metadata.stopping.L*.selection` reports collected versus selected scores and category shares.

### Diagnostics

`diagnostics.balance` records:

- `ideal`: equal quotas before constraints, including deterministic integer remainders.
- `desired`: feasible allocation after required traps and available capacity.
- `actual`: selected counts for all five categories, including zeros.
- `capacity` and `capacity_basis`: retained pool counts; normally `bounded_pool`, **not an exhaustive census of corpus evidence**. A saturated retained category can have more candidates in the source.
- `shortages`: category deficit against ideal and reason (`capacity` or required traps elsewhere).
- `mandatory`, `category_order`, `imbalance`, `context_size`, and `distractors`.

Other diagnostics retain `distractor_categories` (ID to exclusive category), `distractor_types` (fine-grained subtype), `category_counts`, `tier_counts`, `paired_gold`, `flipping_ids`, `traps`, `gold_slots`, and `post_cutoff_ids`.

Scarce categories are not guaranteed to be present if their eligible capacity is zero. Report actual mix at each N/difficulty rather than claiming perfect balance. Requiring all five variants conditions the family sample on the ability to reach the largest context. There is no per-company or per-broker facet cap in the v7 family sampler; proposals are deterministic and effective duplicate questions are rejected, but entity diversity is not guaranteed.

## 5. Hardness and answer integrity

Default `--hardness hard` retains off-record-day cutoff/window rules, mandatory temporal boundary traps and an answer-flipping hard trap in every context. `--max-margin F` optionally keeps close L2/L3 comparisons.

An answer flip must produce a **valid, different** answer. Creating an undefined growth rate through a nonpositive base, or turning a comparison into a tie, does not qualify. Gold L3 start values remain positive. Unrelated background records need not change a private answer; the context-level mandatory trap satisfies the flip requirement.

`--hardness standard` relaxes hard cutoff and trap requirements but still requires a valid answer flip. It continues to use v7 fixed sizes, typed categories and broader context pools; it does **not** reproduce the old v6 generator. Both modes permit eligible future evidence. `--include-post-cutoff` is retained for legacy internal paths; future evidence is enabled for v7 regardless of that flag.

## 6. Visible evidence and leakage prevention

| Domain | Visible fields | Stored only |
| --- | --- | --- |
| Broker (`broker-evidence-v2`) | evidence_id, date, ticker, firm, currentPriceTarget, priorPriceTarget | No additional evidence fields |
| EDGAR (`edgar-evidence-v3`) | evidence_id, cik, ticker, entity_name, taxonomy, item, unit, start, end, val, accn, form, filed | concept |

`retriever_payload()` exposes only `question` and the schema's visible `evidence_list` fields. Never pass category lists, the union, diagnostics, parameters, golden conditions, private answer, difficulty, template ID or pairing metadata to a method. EDGAR evidence has no `label` or `source_url`. Existing semantic models continue to describe the visible evidence, not the private labels.

RAG remains non-generative ranked retrieval: lexical or embedding methods rank evidence and directly return the required number of IDs. These generator changes do not add an LLM selector or reader.

## 7. Evaluation

For a prediction list, retain duplicates/format violations as separate validation errors; use unique predicted IDs for set metrics.

- Primary: exact set match with `golden_evidence_ids`.
- Retrieval precision and recall against gold.
- For each active category: number of predicted IDs in that category and fraction of predictions assigned to it.
- Exposure-normalized category selection: selected category IDs divided by available category IDs in that context. Use N/A when capacity in the context is zero.
- Unknown IDs outside the context: report separately as hallucinated/invalid IDs, never random distractors.
- Optionally split by fine-grained trap type, future-date flag and tier. These dimensions can overlap; do not add them to the mutually exclusive category counts.

Stratify results by domain, level and N. Show actual category exposure and shortages with accuracy; especially at N=1000, temporal scarcity can materially change the comparison. Keep whole families together when partitioning datasets or bootstrapping uncertainty.

## 8. Generation and outputs

Place the three replacement Python files at the existing repository root and add this document there. Keep the repository's existing `download_edgar.py`: the EDGAR generator imports its `CONCEPTS` mapping. The ZIP is a patch bundle, not a standalone copy of all repository dependencies. Python 3.10+ and `pyarrow` are needed, together with the dependencies imported by the existing downloader module.

From that repository, once the raw input files are present:

```bash
python generate_broker_benchmark.py
python generate_edgar_benchmark.py
```

The defaults are equivalent to:

```bash
python generate_broker_benchmark.py --context-sizes 10 50 100 500 1000 --questions-per-level 50 --max-context-size 1000 --hardness hard
python generate_edgar_benchmark.py --context-sizes 10 50 100 500 1000 --questions-per-level 50 --max-context-size 1000 --hardness hard
```

Default input paths, relative to the scripts' directory:

- `artifacts/raw/broker_revisions.json`
- `artifacts/raw/broker_splits.json` (optional, but without it L3 split-window protection is unavailable and a warning is emitted)
- `artifacts/raw/edgar_facts.json`

Default outputs:

- `artifacts/benchmarks/broker.parquet`: 750 examples.
- `artifacts/benchmarks/edgar.parquet`: 750 examples.
- Each has `.audit.parquet` and `.metadata.parquet` sidecars, excluded from the 1500-example total.

These paths resolve from the scripts' directory rather than the shell's current directory. Use `--input`, `--output`, and broker `--splits` to select different paths. Existing output/sidecar files are protected unless `--overwrite` is given. Partial source downloads require explicit `--allow-partial` and remain identified as partial in source metadata.

There are no automatic `filtered10`, `filtered20` or `filtered30` copies in v7. The main output already has the exact requested matrix. Radius, fill-budget, fill-spacing, facet-cap, target-per-size and filter options remain for legacy helpers but do not control the v7 matrix. Use `--questions-per-level` for its per-cell count.

Safety limits remain 400000 candidate attempts per level for broker and 200000 for EDGAR, with a stall limit of 20000 attempts without progress. Increase candidate/stall limits only when the source has adequate eligible evidence; increasing them cannot create missing temporal histories. A failed run does not publish a partial new benchmark. Existing previously published files, if any, remain old outputs rather than results of the failed run.

## 9. Verification and practical limitations

Embedded offline tests are included in the three delivered Python files:

```bash
python generate_broker_benchmark.py --self-test
python generate_edgar_benchmark.py --self-test
python -c "import pipeline_common as p; p.self_test_balanced_contexts()"
```

They cover all three levels at all five sizes on synthetic source fixtures, nested families, deterministic reruns, category membership, temporal boundaries, aliases/hidden concepts, valid answer flips, label leakage, tampering, allocation shortages, incomplete-family rejection and shared Parquet round trips. Production generation runs preflight self-tests by default; `--skip-preflight` explicitly skips them. Both gold resolvers and record-level integrity checks still run during generation.

No production benchmark is included in this source-only delivery, and reaching 50 qualifying families on the user's actual source has not been verified. Existing repository-wide compatibility tests import retrieval modules that are absent from this checkout; the old expectation of automatically generated filtered copies is also intentionally obsolete. The v4 schema adds columns, so external consumers that enforce an exact old column set must be updated; retaining `distractor_ids` does not guarantee compatibility with every downstream reader.

Generation retains the eligible source snapshot and indexes in memory, although broad candidate expansion and output spooling limit additional per-question/output memory. Large source snapshots still need sufficient RAM. Large contexts can also exceed an evaluated model's token limit: never silently truncate the evidence and still score against the original gold; report overflow or use an explicitly documented retrieval strategy.

Financial limitations remain: report/filed dates are not proven point-in-time API availability, firm normalization only detects case/punctuation aliases, EDGAR changes may reflect recasts/splits/errors rather than formal restatements, fiscal-year labels use the end-date calendar year, and faster expense growth is not necessarily better performance.
