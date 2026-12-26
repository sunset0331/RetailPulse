"""Run the Phase 2 mining steps on the silver tables.

Usage (from the repo root, after scripts/run_silver.py):
    python scripts/run_mining.py --lake <lakehouse folder> --out <results folder> [--steps rules]

Each step writes to <out>/<step>/; <out>/mining.json records the time split, the steps
run and their seconds.

  rules  FP-Growth basket rules: rules.json (summary and highlights), rules.csv (every
         rule, with its improvement over its shorter rules), itemsets.csv, stability.csv
         (year one's rules measured on year two), cross_check.csv (pair counts against
         Phase 1's MapReduce)
"""

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from retailpulse import rules, split  # noqa: E402
from retailpulse.spark import session  # noqa: E402

HIGHLIGHT_SUPPORT = 0.002   # highlights skip rules in fewer than 0.2 % of baskets (all are in rules.csv)
NOT_SHOWN = {"Unknown"}     # H&M's own catch-all product type: counted, but a rule about it says nothing


def _records(df, columns):
    out = df[columns].copy()
    for c in ("support", "confidence", "lift", "best_shorter_confidence", "improvement"):
        if c in out:
            out[c] = out[c].round(5 if c == "support" else 4)
    return out.to_dict("records")


def rules_step(spark, tx, articles, out: Path, phase1: Path) -> dict:
    b = rules.baskets(tx, articles).cache()
    basket_profile = rules.profile(b)
    sets, found, n = rules.mine(b)
    b.unpersist()
    found = found.join(rules.improvement(found, sets, n))
    check = rules.cross_check(sets, n, phase1)

    # the full-data rules are written before the slower year-on-year check, so a failure there keeps them
    out.mkdir(parents=True, exist_ok=True)
    rules.flat(found).to_csv(out / "rules.csv", index=False)
    sets.assign(items=sets["items"].map(" + ".join), support=(sets["freq"] / n).round(6)).to_csv(
        out / "itemsets.csv", index=False)
    if check:
        import pandas as pd

        pd.DataFrame(check.pop("pairs")).to_csv(out / "cross_check.csv", index=False)
    print(f"rules: {len(found)} rules from {n} baskets; cross-check {json.dumps(check)}", flush=True)

    stab_summary, stab = rules.stability(tx, articles)
    rules.flat(stab).to_csv(out / "stability.csv", index=False)
    summary = summarise(found, sets, basket_profile, check, stab_summary)
    (out / "rules.json").write_text(json.dumps(summary, indent=2, default=str))
    return summary


def summarise(found, sets, basket_profile: dict, check, stab_summary: dict) -> dict:
    """The rules step's summary and highlights, from the mined tables (no Spark)."""
    import pandas as pd

    named = pd.Series([not (set(a) | {c}) & NOT_SHOWN for a, c in zip(found.antecedent, found.consequent)],
                      index=found.index, dtype=bool)
    candidates = found[(found.support >= HIGHLIGHT_SUPPORT) & named]
    pairs = rules.flat(rules.distinct_sets(candidates[candidates["size"] == 2]))
    longer = rules.flat(rules.distinct_sets(candidates[candidates["size"] > 2], by="improvement")
                        .sort_values("improvement", ascending=False))
    cols = ["rule", "baskets", "support", "confidence", "lift"]
    gains = found["improvement"] >= rules.MIN_IMPROVEMENT
    summary = {
        "level": rules.LEVEL, "min_support": rules.MIN_SUPPORT, "min_confidence": rules.MIN_CONFIDENCE,
        "baskets": basket_profile,
        "itemsets_by_size": {str(k): int(v) for k, v in sets["size"].value_counts().sort_index().items()},
        "rules": len(found),
        "rules_by_size": {str(k): int(v) for k, v in found["size"].value_counts().sort_index().items()},
        "min_improvement": rules.MIN_IMPROVEMENT,
        "rules_with_min_improvement_by_size": {str(k): int(v) for k, v in
                                               found[gains]["size"].value_counts().sort_index().items()},
        "share_of_longer_rules_with_min_improvement": round(float(gains[found["size"] > 2].mean()), 4)
                                                      if (found["size"] > 2).any() else None,
        "highlight_min_support": HIGHLIGHT_SUPPORT, "highlights_leave_out": sorted(NOT_SHOWN),
        "top_pairs_by_lift": _records(pairs.head(15), cols),
        "top_longer_by_improvement": _records(longer.head(15), cols + ["best_shorter_rule", "best_shorter_confidence",
                                                                      "improvement"]),
        "lowest_lift_pairs": _records(pairs.sort_values("lift").head(10), cols),
        "cross_check": check,
        "stability": stab_summary,
    }
    return summary


STEPS = {"rules": rules_step}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="4g")
    parser.add_argument("--steps", default=",".join(STEPS), help=f"comma-separated, from: {', '.join(STEPS)}")
    parser.add_argument("--phase1", type=Path, default=ROOT / "outputs" / "concepts",
                        help="Phase 1's concepts results, for the MapReduce cross-check")
    args = parser.parse_args()
    steps = [s for s in args.steps.split(",") if s]
    unknown = set(steps) - set(STEPS)
    if unknown:
        parser.error(f"unknown steps: {sorted(unknown)}")

    spark = session("retailpulse-mining", memory=args.memory)
    tx = spark.read.format("delta").load(f"{args.lake}/silver/transactions")
    articles = spark.read.format("delta").load(f"{args.lake}/silver/articles")
    last = split.last_day(tx)
    args.out.mkdir(parents=True, exist_ok=True)
    run = {"last_day": str(last), "windows": {k: w.as_dict() for k, w in split.all_windows(last).items()},
           "steps": steps, "seconds": {}}
    for name in steps:
        start = time.time()
        result = STEPS[name](spark, tx, articles, args.out / name, args.phase1)
        run["seconds"][name] = round(time.time() - start, 1)
        print(f"{name} ({run['seconds'][name]} s): {json.dumps(result, default=str)[:1500]}", flush=True)
    (args.out / "mining.json").write_text(json.dumps(run, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
