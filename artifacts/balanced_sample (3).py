#!/usr/bin/env python3
"""
Balanced 20% sample of the broker and edgar benchmarks, with matching
metadata files.

Each benchmark has 150 base questions (50 per difficulty L1/L2/L3), and every
base question appears at all 5 context sizes (10, 50, 100, 500, 1000), giving
750 rows = 15 cells x 50. The sample picks 10 base questions per difficulty
and keeps all 5 context sizes for each one:

    30 base questions x 5 context sizes = 150 rows, 10 per (difficulty, size)

Sampling whole base questions (instead of 10 random rows per cell) means the
same questions appear at every context size, so differences across context
sizes are not mixed up with differences between questions.

Outputs go in the same folder as the inputs, no subfolders:
    broker_sample.parquet   broker_sample.metadata.parquet
    edgar_sample.parquet    edgar_sample.metadata.parquet

The sample data keeps the original schema and row order. The sample metadata
keeps the same rows (artifact, key, value) and the same schema; values that
describe the item set are recomputed for the sample:
    actual_examples, item_count, unique_base_questions, coverage, matrix,
    template_mix, diversity, item_mix, items_sha256, file, metadata_file
All other values, including every "audit" row, are copied unchanged.

Usage:
    python balanced_sample.py benchmarks/
    python balanced_sample.py benchmarks/ --datasets broker edgar --seed 42 --per-level 10

Requires: pyarrow  (pip install pyarrow)
"""

import argparse
import hashlib
import json
import random
import sys
from collections import Counter
from pathlib import Path


def dumps(obj):
    # Matches the formatting of the original metadata values
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


# ---------------------------------------------------------------- selection

def select_rows(base_ids, difficulty, context_size, per_level, seed):
    """Return sorted row positions: per_level base questions per difficulty,
    each with all of its context sizes."""
    sizes = sorted(set(context_size))
    families = {}  # base_id -> (difficulty, [row positions])
    for i, (b, d) in enumerate(zip(base_ids, difficulty)):
        if b in families and families[b][0] != d:
            sys.exit(f"base_id {b} has more than one difficulty")
        families.setdefault(b, (d, []))[1].append(i)

    for b, (_, rows) in families.items():
        got = sorted(context_size[i] for i in rows)
        if got != sizes:
            sys.exit(f"base_id {b} does not have exactly one row per context "
                     f"size: {got} (expected {sizes})")

    rng = random.Random(seed)
    picked = []
    for d in sorted({d for d, _ in families.values()}):
        pool = sorted(b for b, (dd, _) in families.items() if dd == d)
        if len(pool) < per_level:
            sys.exit(f"difficulty {d} has only {len(pool)} base questions")
        for b in rng.sample(pool, per_level):
            picked.extend(families[b][1])
    return sorted(picked)


# ----------------------------------------------------------------- metadata

def entity_ciks(p):
    ents = [p["entity"]] if "entity" in p else p.get("entities", [])
    return {e["cik"] for e in ents}


def item_label(p):
    return p["item"] if "item" in p else "+".join(p["items"])


def recompute(cols, wanted):
    """Item-set statistics, computed the same way as in the original files.
    cols: dict of column name -> list of values (sampled rows only).
    wanted: the 'benchmark' keys present in this dataset's metadata; keys that
    a dataset does not have (e.g. broker has no item_mix) are skipped."""
    diff, size = cols["difficulty"], cols["context_size"]
    params = [json.loads(p) for p in cols["parameters"]]
    n = len(diff)

    cells = Counter(zip(diff, size))
    coverage = [{"context_size": s, "difficulty": d, "generated": cells[(d, s)]}
                for d in sorted(set(diff)) for s in sorted(set(size))]
    matrix = {f"L{d}": {str(s): cells[(d, s)] for s in sorted(set(size))}
              for d in sorted(set(diff))}
    diversity = {}
    for d in (sorted(set(diff)) if "diversity" in wanted else []):
        idx = [i for i in range(n) if diff[i] == d]
        diversity[f"L{d}"] = {
            "base_questions": len({cols["base_id"][i] for i in idx}),
            "companies": len(set().union(*(entity_ciks(params[i]) for i in idx))),
            "examples": len(idx),
        }
    stats = {
        "actual_examples": n,
        "item_count": n,
        "unique_base_questions": len(set(cols["base_id"])),
        "coverage": coverage,
        "matrix": matrix,
        "template_mix": dict(Counter(cols["template_id"])),
        "diversity": diversity,
        # Recipe of the original generator is unknown; this is the SHA-256 of
        # the sample's example_ids, sorted, one per line.
        "items_sha256": hashlib.sha256(
            "\n".join(sorted(cols["example_id"])).encode()).hexdigest(),
    }
    if "item_mix" in wanted:
        stats["item_mix"] = dict(Counter(item_label(p) for p in params))
    return {k: v for k, v in stats.items() if k in wanted}


def update_metadata(artifacts, keys, values, stats, data_out, meta_out):
    """Return the new value column. Only 'benchmark' rows whose key exists in
    the original are changed; no rows are added or removed."""
    new = dict(stats)
    new["file"], new["metadata_file"] = str(data_out), str(meta_out)
    out = []
    for a, k, v in zip(artifacts, keys, values):
        out.append(dumps(new[k]) if a == "benchmark" and k in new else v)
    return out


# ---------------------------------------------------------------------- I/O

def write_like(table, path, compression_level=3):
    import pyarrow.parquet as pq
    pq.write_table(table, path, compression="zstd",
                   compression_level=compression_level,
                   use_dictionary=False, data_page_version="1.0",
                   row_group_size=1000)


def sample_dataset(folder, name, per_level, seed):
    import pyarrow as pa
    import pyarrow.parquet as pq

    data_in = folder / f"{name}.parquet"
    meta_in = folder / f"{name}.metadata.parquet"
    data_out = folder / f"{name}_sample.parquet"
    meta_out = folder / f"{name}_sample.metadata.parquet"
    for p in (data_in, meta_in):
        if not p.exists():
            sys.exit(f"Not found: {p}")

    data = pq.read_table(data_in)
    meta = pq.read_table(meta_in)
    print(f"\n=== {name}: {data.num_rows} rows, metadata {meta.num_rows} rows ===")

    rows = select_rows(data.column("base_id").to_pylist(),
                       data.column("difficulty").to_pylist(),
                       data.column("context_size").to_pylist(),
                       per_level, seed)
    sample = data.take(pa.array(rows, type=pa.int64()))

    cols = {c: sample.column(c).to_pylist() for c in
            ("example_id", "base_id", "difficulty", "context_size",
             "template_id", "parameters")}
    meta_keys = meta.column("key").to_pylist()
    meta_art = meta.column("artifact").to_pylist()
    wanted = {k for a, k in zip(meta_art, meta_keys) if a == "benchmark"}
    stats = recompute(cols, wanted)

    # Print the grid as a check
    cells = Counter(zip(cols["difficulty"], cols["context_size"]))
    sizes = sorted({s for _, s in cells})
    print("difficulty x context_size:")
    print("      " + "".join(f"{s:>6}" for s in sizes))
    for d in sorted({d for d, _ in cells}):
        print(f"  L{d}  " + "".join(f"{cells[(d, s)]:>6}" for s in sizes))
    assert len(set(cells.values())) == 1, "sample is not balanced"

    new_values = update_metadata(meta_art, meta_keys,
                                 meta.column("value").to_pylist(),
                                 stats, data_out.resolve(), meta_out.resolve())
    i = meta.schema.get_field_index("value")
    meta_sample = meta.set_column(i, meta.schema.field(i),
                                  pa.array(new_values, type=meta.schema.field(i).type))

    # keep any schema-level metadata from the originals
    sample = sample.replace_schema_metadata(data.schema.metadata)
    meta_sample = meta_sample.replace_schema_metadata(meta.schema.metadata)

    write_like(sample, data_out)
    write_like(meta_sample, meta_out)
    print(f"{sample.num_rows} rows from {len(set(cols['base_id']))} base questions")
    print(f"Wrote {data_out}\nWrote {meta_out}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("folder", help="folder with <name>.parquet and <name>.metadata.parquet")
    ap.add_argument("--datasets", nargs="+", default=["broker", "edgar"])
    ap.add_argument("--per-level", type=int, default=10,
                    help="base questions per difficulty (default 10 = 20%% of 50)")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    folder = Path(args.folder)
    for name in args.datasets:
        sample_dataset(folder, name, args.per_level, args.seed)


if __name__ == "__main__":
    main()
