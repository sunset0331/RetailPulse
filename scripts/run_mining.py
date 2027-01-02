"""Run the Phase 2 mining steps on the silver tables.

Usage (from the repo root, after scripts/run_silver.py):
    python scripts/run_mining.py --lake <lakehouse folder> --out <results folder> [--steps rules]

Each step writes to <out>/<step>/; <out>/mining.json records the time split, the steps
run and their seconds.

  rules  FP-Growth basket rules: rules.json (summary and highlights), rules.csv (every
         rule, with its improvement over its shorter rules), itemsets.csv, stability.csv
         (year one's rules measured on year two), cross_check.csv (pair counts against
         Phase 1's MapReduce)
  segments  RFM segments by the dbt rules (checked against Phase 1's dbt counts) and
         K-means clusters chosen by silhouette: segments.json, profile.csv (one row per
         cluster), kmeans_vs_rfm.csv (customers by cluster and RFM segment)
  repeat  will a customer buy again in the next 28 days: recency rule, logistic
         regression and GBT trained on 29 Jul and scored on 26 Aug: repeat.json,
         deciles.csv (calibration and lift by decile), importances.csv
  recommend  12 articles per customer, scored with MAP@12 on the week after 9 Sep (tuning)
         and the week after 16 Sep (final, scored once): popularity, repurchase, bought
         together, ALS, similar text, and their blend: recommend.json, map12.csv (by
         window, model and customer group)
  forecast  weekly units per department, forecast 1 to 4 weeks ahead from each of the last
         12 origins (naive, seasonal naive, gradient boosting), and unusual weeks:
         forecast.json, scores.csv (WAPE and MASE by model and horizon), backtest.csv,
         weekly_departments.csv, unusual_weeks.csv
"""

import argparse
import json
import sys
import time
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from retailpulse import features, forecast, recommend, repeat, rules, segments, split  # noqa: E402
from retailpulse.spark import session  # noqa: E402

HIGHLIGHT_SUPPORT = 0.002   # highlights skip rules in fewer than 0.2 % of baskets (all are in rules.csv)
NOT_SHOWN = {"Unknown"}     # H&M's own catch-all product type: counted, but a rule about it says nothing


def _records(df, columns):
    out = df[columns].copy()
    for c in ("support", "confidence", "lift", "best_shorter_confidence", "improvement"):
        if c in out:
            out[c] = out[c].round(5 if c == "support" else 4)
    return out.to_dict("records")


def rules_step(spark, tx, articles, out: Path, args) -> dict:
    phase1 = args.phase1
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


def segments_step(spark, tx, articles, out: Path, args) -> dict:
    as_of = split.last_day(tx) + timedelta(days=1)   # all history, as Phase 1's RFM on the last day
    feats = features.as_of(tx, articles, as_of).cache()
    rfm = segments.rfm(feats).cache()
    counts = {r["segment"]: int(r["count"]) for r in rfm.groupBy("segment").count().collect()}
    check = segments.rfm_check(counts, args.warehouse / "olap" / "business_rfm_segments.csv")
    print(f"segments: RFM {counts}; dbt check {json.dumps(check)}", flush=True)

    k, silhouettes, assigned = segments.kmeans(segments.inputs(feats))
    numbered = segments.numbered(assigned, feats).cache()
    profile = segments.profile(numbered, feats)
    table = segments.crosstab(numbered, rfm)
    out.mkdir(parents=True, exist_ok=True)
    profile.to_csv(out / "profile.csv", index=False)
    table.to_csv(out / "kmeans_vs_rfm.csv")
    shares = table.div(table.sum(axis=1), axis=0)
    summary = {
        "as_of": str(as_of), "customers": int(feats.count()),
        "rfm_counts": {s: counts.get(s, 0) for s in segments.SEGMENTS}, "rfm_check": check,
        "kmeans_inputs": segments.INPUTS, "k_range": [min(segments.K_RANGE), max(segments.K_RANGE)],
        "silhouette": {str(key): v for key, v in silhouettes.items()}, "k": k,
        "adjusted_rand_vs_rfm": round(segments.adjusted_rand(table), 4),
        "largest_rfm_segment_per_cluster": {str(i): {"segment": shares.loc[i].idxmax(),
                                                     "share": round(float(shares.loc[i].max()), 4)} for i in shares.index},
        "profile": profile.to_dict("records"),
    }
    (out / "segments.json").write_text(json.dumps(summary, indent=2, default=str))
    for df in (numbered, rfm, feats):
        df.unpersist()
    return summary


def repeat_step(spark, tx, articles, out: Path, args) -> dict:
    windows = split.classifier_windows(split.last_day(tx))
    train = repeat.dataset(tx, articles, windows["train"]).cache()
    test = repeat.dataset(tx, articles, windows["test"]).cache()
    logistic, gbt = repeat.fit_logistic(train), repeat.fit_gbt(train)

    metrics, tables = {}, []
    for name, make, probabilities in (("recency_rule", lambda: repeat.recency_rule(test), False),
                                      ("logistic", lambda: repeat.scored(logistic, test, logs=True), True),
                                      ("gbt", lambda: repeat.scored(gbt, test), True)):
        df = make().cache()
        metrics[name], table = repeat.evaluate(df, probabilities=probabilities)
        tables.append(table.assign(model=name))
        df.unpersist()
        print(f"repeat: {name} {metrics[name]}", flush=True)

    import pandas as pd

    out.mkdir(parents=True, exist_ok=True)
    pd.concat(tables)[["model", "decile", "customers", "buyers", "buy_rate", "mean_score"]].to_csv(
        out / "deciles.csv", index=False)
    imp = repeat.importances(gbt, logistic)
    imp.to_csv(out / "importances.csv", index=False)
    rate = lambda df: round(float(df.agg({"bought": "mean"}).first()[0]), 4)  # noqa: E731
    summary = {
        "windows": {k: w.as_dict() for k, w in windows.items()},
        "customers": {"train": int(train.count()), "test": int(test.count())},
        "base_rate": {"train": rate(train), "test": rate(test)},
        "gbt_settings": repeat.GBT, "metrics": metrics,
        "top_features": imp.head(8).to_dict("records"),
    }
    (out / "repeat.json").write_text(json.dumps(summary, indent=2, default=str))
    train.unpersist(), test.unpersist()
    return summary


def recommend_step(spark, tx, articles, out: Path, args) -> dict:
    windows = split.recommender_windows(split.last_day(tx))
    models = ("popularity", "repurchase", "bought_together", "als", "similar_text")
    summary = {"windows": {k: w.as_dict() for k, w in windows.items()}, "k": recommend.K,
               "active_days": recommend.ACTIVE_DAYS, "results": {}}
    rows, weights = [], None
    for name in ("tune", "final"):
        w = windows[name]
        hist = split.history(tx, w).cache()
        truth = recommend.truth_of(tx, w)
        customers = sorted(truth)
        groups = recommend.groups_of(hist, customers, w.start)
        fallback = recommend.popular(hist, w.start)
        lists, seconds = {}, {}
        for model in models:
            t0 = time.time()
            lists[model] = {} if model == "popularity" else (
                recommend.repurchase(hist, customers, w.start) if model == "repurchase" else
                recommend.bought_together(hist, customers, w.start) if model == "bought_together" else
                recommend.als(hist, customers, w.start) if model == "als" else
                recommend.similar_text(hist, articles, customers, w.start))
            seconds[model] = round(time.time() - t0, 1)
            print(f"recommend {name}: {model} for {len(lists[model])} of {len(customers)} customers "
                  f"in {seconds[model]} s", flush=True)
        if name == "tune":
            weights = recommend.tune_blend(lists, truth, fallback)
        lists["blend"] = recommend.blend(lists, weights, customers, fallback)
        result = {"customers": len(customers),
                  "group_sizes": {g: sum(v == g for v in groups.values()) for g in recommend.GROUPS},
                  "models": {}, "blend_weights": weights}
        for model, l in lists.items():
            score = recommend.evaluate(l, truth, groups, fallback)
            result["models"][model] = {**score, "coverage": round(len(l) / len(customers), 4) if model != "popularity" else 1.0,
                                       "seconds": seconds.get(model)}
            rows.append({"window": name, "model": model, "group": "all", "customers": score["customers"],
                         "map12": score["map12"]})
            rows += [{"window": name, "model": model, "group": g, **v} for g, v in score["by_group"].items()]
            print(f"recommend {name}: {model} MAP@12 {score['map12']}", flush=True)
        summary["results"][name] = result
        hist.unpersist()

    import pandas as pd

    out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(out / "map12.csv", index=False)
    (out / "recommend.json").write_text(json.dumps(summary, indent=2, default=str))
    return summary


def forecast_step(spark, tx, articles, out: Path, args) -> dict:
    import pandas as pd
    from pyspark.sql import functions as F

    series = forecast.weekly(tx, articles)
    first = tx.agg(F.min("purchase_date")).first()[0]
    grid, names = forecast.complete(series, first)
    print(f"forecast: {len(grid)} departments x {grid.shape[1]} weeks", flush=True)
    predictions = forecast.backtest(grid)
    table = forecast.scores(predictions)
    weeks, flags = forecast.unusual_weeks(grid)

    out.mkdir(parents=True, exist_ok=True)
    long = grid.stack().rename("units").reset_index().rename(columns={"level_1": "week"})
    long.columns = ["department_no", "week", "units"]
    long.insert(1, "department_name", long.department_no.map(names))
    long.to_csv(out / "weekly_departments.csv", index=False)
    predictions.to_csv(out / "backtest.csv", index=False)
    table.to_csv(out / "scores.csv", index=False)
    weeks.to_csv(out / "unusual_weeks.csv", index=False)
    wape = table.pivot(index="horizon", columns="model", values="wape")
    kept_units = float(grid.to_numpy().sum())
    in_grid = pd.to_datetime(series.week).dt.date >= grid.columns[0]          # the same weeks the grid covers
    all_units = float(series[in_grid].units.sum())
    summary = {
        "departments": {"kept": int(len(grid)), "all": int(series.department_no.nunique()),
                        "share_of_units": round(kept_units / all_units, 4) if all_units else None},
        "weeks": {"count": int(grid.shape[1]), "first": str(grid.columns[0]), "last": str(grid.columns[-1])},
        "origins": forecast.ORIGINS, "horizons": list(forecast.HORIZONS), "min_coverage": forecast.MIN_COVERAGE,
        "scores": table.to_dict("records"),
        "best_by_horizon": {str(h): wape.loc[h].idxmin() for h in wape.index},
        "unusual": {"z_flag": forecast.Z_FLAG, "department_weeks_flagged": int(flags.to_numpy().sum()),
                    "share_of_department_weeks": round(float(flags.to_numpy().mean()), 4),
                    "company_wide_weeks": weeks.assign(week=weeks.week.astype(str)).to_dict("records") if len(weeks) else []},
    }
    (out / "forecast.json").write_text(json.dumps(summary, indent=2, default=str))
    return summary


STEPS = {"rules": rules_step, "segments": segments_step, "repeat": repeat_step, "recommend": recommend_step,
         "forecast": forecast_step}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="4g")
    parser.add_argument("--steps", default=",".join(STEPS), help=f"comma-separated, from: {', '.join(STEPS)}")
    parser.add_argument("--phase1", type=Path, default=ROOT / "outputs" / "concepts",
                        help="Phase 1's concepts results, for the MapReduce cross-check")
    parser.add_argument("--warehouse", type=Path, default=ROOT / "outputs" / "warehouse",
                        help="Phase 1's warehouse results, for the RFM check against dbt")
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
        result = STEPS[name](spark, tx, articles, args.out / name, args)
        run["seconds"][name] = round(time.time() - start, 1)
        print(f"{name} ({run['seconds'][name]} s): {json.dumps(result, default=str)[:1500]}", flush=True)
    (args.out / "mining.json").write_text(json.dumps(run, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
