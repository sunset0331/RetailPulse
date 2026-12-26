"""
Association rules on baskets, with FP-Growth (Spark MLlib).

A basket is one customer's purchases on one day, the same definition Phase 1's MapReduce
job used, and the items are product types (130 of them), so a rule reads "customers who
buy a bikini top that day also buy a swimwear bottom".

  support     share of all baskets holding every item of the rule
  confidence  of the baskets holding the left side, the share also holding the right side
  lift        confidence divided by the right side's own support: how many times more
              often the items share a basket than if they were bought independently.
              Above 1, bought together; below 1, together less often than chance.

Why FP-Growth and not Apriori: Apriori finds frequent item sets level by level and scans
the data once per level, generating candidate sets in between. FP-Growth compresses the
baskets into a prefix tree (the FP-tree) once, then grows frequent sets from it without
candidates. Both rest on the same fact: every subset of a frequent set is frequent (the
Apriori property), which is also why a rule's parts can always be looked up among the
frequent sets (see measure()).

Long rules are often redundant: "bikini top + dress -> swimwear bottom" has a high lift
only because "bikini top -> swimwear bottom" does. Improvement (Bayardo, Agrawal and
Gunopulos, 1999) measures what the extra items add: the rule's confidence minus the best
confidence of any shorter rule with the same right side, the empty left side included
(its confidence is the right side's own support). See improvement().

Two checks travel with the results:
  - its pair counts must equal Phase 1's MapReduce counts exactly (two independent
    implementations of the same count);
  - rules mined on the first year are measured again on the second, since rules found by
    searching thousands of combinations can be chance patterns of one period.
"""

from __future__ import annotations

import csv
import json
from datetime import timedelta
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

LEVEL = "product_type_name"
MIN_SUPPORT = 0.001      # 0.1 % of baskets: about 9,000 of H&M's 9.08 million
MIN_CONFIDENCE = 0.05
MIN_IMPROVEMENT = 0.05   # a longer rule counts as adding something when it beats its shorter rules by 5 points


def baskets(tx, articles, level: str = LEVEL):
    """One row per basket (customer, day): the distinct items at `level`, sorted."""
    from pyspark.sql import functions as F

    names = articles.select("article_id", F.col(level).alias("item"))
    return (tx.select("customer_id", "purchase_date", "article_id")
            .join(F.broadcast(names), "article_id", "left")
            .withColumn("item", F.coalesce("item", F.lit("Unknown")))   # as Phase 1 did
            .groupBy("customer_id", "purchase_date")
            .agg(F.array_sort(F.collect_set("item")).alias("items")))


def profile(b) -> Dict:
    """Basket count and size: single-item baskets count in every support but form no rule."""
    from pyspark.sql import functions as F

    sizes = {r["size"]: r["count"] for r in b.groupBy(F.size("items").alias("size")).count().collect()}
    n = sum(sizes.values())
    items = b.select(F.explode("items")).distinct().count()
    return {"baskets": n, "distinct_items": items,
            "mean_items_per_basket": round(sum(k * v for k, v in sizes.items()) / n, 3) if n else 0.0,
            "share_single_item": round(sizes.get(1, 0) / n, 4) if n else 0.0,
            "baskets_by_size": _by_size(sizes)}


def _by_size(sizes: Dict[int, int]) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for k, v in sorted(sizes.items()):
        key = "5+" if k >= 5 else str(k)
        out[key] = out.get(key, 0) + v
    return out


def mine(b, min_support: float = MIN_SUPPORT, min_confidence: float = MIN_CONFIDENCE):
    """Frequent item sets and rules, as pandas tables (thousands of rows, not millions).

    itemsets: items (sorted tuple), size, freq (baskets)
    rules:    antecedent (sorted tuple), consequent (one item), size, baskets, support,
              confidence, lift
    """
    import pandas as pd
    from pyspark.ml.fpm import FPGrowth
    from pyspark.sql import functions as F

    n = b.count()
    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence).fit(b)
    sets = model.freqItemsets.select(F.array_sort("items").alias("items"), "freq").toPandas()
    sets["items"] = sets["items"].map(tuple)
    sets["size"] = sets["items"].map(len)
    rules = (model.associationRules
             .select(F.array_sort("antecedent").alias("antecedent"), F.col("consequent")[0].alias("consequent"),
                     "support", "confidence", "lift").toPandas())
    rules["antecedent"] = rules["antecedent"].map(tuple)
    rules["size"] = rules["antecedent"].map(len) + 1
    rules["baskets"] = (rules["support"] * n).round().astype("int64")
    order = ["antecedent", "consequent", "size", "baskets", "support", "confidence", "lift"]
    return (sets.sort_values(["size", "freq"], ascending=[True, False]).reset_index(drop=True),
            rules[order].sort_values("lift", ascending=False).reset_index(drop=True), n)


def measure(rules, itemsets, n: int):
    """Support, confidence and lift of each rule, computed from item-set counts alone.

    A rule's left side, right side and union are all subsets of the union, so when the
    union is frequent all three counts are in `itemsets` (the Apriori property). Rules
    whose union is not frequent in these item sets get NaN.
    """
    import numpy as np
    import pandas as pd

    freq = dict(zip(itemsets["items"], itemsets["freq"]))
    rows = []
    for a, c in zip(rules["antecedent"], rules["consequent"]):
        both = freq.get(tuple(sorted(a + (c,))))
        if both is None:
            rows.append((np.nan, np.nan, np.nan))
            continue
        rows.append((both / n, both / freq[tuple(a)], (both / freq[tuple(a)]) / (freq[(c,)] / n)))
    return pd.DataFrame(rows, columns=["support", "confidence", "lift"], index=rules.index)


def improvement(rules, itemsets, n: int):
    """What each rule's left side adds over its shorter versions.

    For A -> c: confidence(A -> c) minus the highest confidence(B -> c) over every proper
    subset B of A, the empty set included (confidence(() -> c) is c's support). Every subset
    of a frequent set is frequent, so all the counts needed are in `itemsets`.
    Returns best_shorter_rule, best_shorter_confidence and improvement, one row per rule.
    """
    from itertools import combinations

    import pandas as pd

    freq = dict(zip(itemsets["items"], itemsets["freq"]))

    def confidence(left, c):
        both = freq[tuple(sorted(left + (c,)))]
        return both / (freq[tuple(sorted(left))] if left else n)

    rows = []
    for a, c in zip(rules["antecedent"], rules["consequent"]):
        a = tuple(a)
        shorter = [sub for k in range(len(a)) for sub in combinations(a, k)]
        best = max(shorter, key=lambda sub: confidence(sub, c))
        best_conf = confidence(best, c)
        rows.append((label(best, c) if best else f"(any basket) -> {c}", best_conf, confidence(a, c) - best_conf))
    return pd.DataFrame(rows, columns=["best_shorter_rule", "best_shorter_confidence", "improvement"], index=rules.index)


def cross_check(itemsets, n: int, phase1: Path) -> Optional[Dict]:
    """FP-Growth's pair counts against Phase 1's MapReduce counts (outputs/concepts)."""
    pairs_csv, summary = phase1 / "cooccurrence_top_pairs.csv", phase1 / "concepts.json"
    if not pairs_csv.exists():
        return None
    freq = dict(zip(itemsets["items"], itemsets["freq"]))
    rows = []
    with open(pairs_csv) as f:
        for r in csv.DictReader(f):
            mine_count = freq.get(tuple(sorted((r["type_a"], r["type_b"]))))
            rows.append({"type_a": r["type_a"], "type_b": r["type_b"], "baskets_mapreduce": int(r["baskets"]),
                         "baskets_fpgrowth": mine_count, "equal": mine_count == int(r["baskets"])})
    phase1_baskets = None
    if summary.exists():
        phase1_baskets = json.loads(summary.read_text()).get("mapreduce_cooccurrence", {}).get("baskets")
    return {"pairs_compared": len(rows), "pairs_equal": sum(r["equal"] for r in rows),
            "baskets_mapreduce": phase1_baskets, "baskets_fpgrowth": n,
            "baskets_equal": phase1_baskets == n, "pairs": rows}


def stability(tx, articles, min_support: float = MIN_SUPPORT, min_confidence: float = MIN_CONFIDENCE,
              level: str = LEVEL) -> Tuple[Dict, "object"]:
    """Mine rules on the first year, then measure the same rules on the rest of the data.

    A basket is one day, so splitting on a date never cuts a basket in two. A pair's two
    rules (A->B, B->A) always share a lift, so each pair is kept once, in its more confident
    direction; counting both would weigh every pair twice. Larger item sets keep every rule,
    since {A,B}->C and {A,C}->B have different lifts.
    """
    from pyspark.sql import functions as F

    first = tx.agg(F.min("purchase_date")).first()[0]
    cut = first + timedelta(days=365)
    early = baskets(tx.where(F.col("purchase_date") < F.lit(cut)), articles, level)
    late = baskets(tx.where(F.col("purchase_date") >= F.lit(cut)), articles, level)
    _, rules1, n1 = mine(early, min_support, min_confidence)
    rules1 = distinct_sets(rules1, pairs_only=True).reset_index(drop=True)
    sets2, _, n2 = mine(late, min_support, min_confidence)
    again = measure(rules1, sets2, n2)
    table = rules1[["antecedent", "consequent", "size", "support", "confidence", "lift"]].rename(
        columns={"support": "support_year1", "confidence": "confidence_year1", "lift": "lift_year1"})
    table["support_year2"], table["confidence_year2"], table["lift_year2"] = again["support"], again["confidence"], again["lift"]
    found = table.dropna(subset=["lift_year2"])
    flipped = found[(found.lift_year1 > 1) != (found.lift_year2 > 1)]
    same_side = 1 - len(flipped) / len(found) if len(found) else float("nan")
    edges = [min_support * k for k in (1, 1.5, 2, 5)] + [1.0]
    bands = {}
    for lo, hi in zip(edges, edges[1:]):
        part = table[(table.support_year1 >= lo) & (table.support_year1 < hi)]
        name = f">= {100 * lo:g} %" if hi == 1.0 else f"{100 * lo:g}-{100 * hi:g} %"
        bands[name] = {"rules": len(part), "share_still_frequent": round(float(part.lift_year2.notna().mean()), 4)
                       if len(part) else None}
    summary = {
        "cut": str(cut), "year1_baskets": n1, "year2_baskets": n2,
        "rules_year1": len(table), "still_frequent_in_year2": len(found),
        "share_still_frequent": round(len(found) / len(table), 4) if len(table) else None,
        "share_lift_same_side_of_1": round(float(same_side), 4) if len(found) else None,
        "lift_rank_correlation": round(rank_correlation(found.lift_year1, found.lift_year2), 4)
                                 if len(found) > 2 else None,
        "median_abs_lift_change": round(float((found.lift_year2 - found.lift_year1).abs().median()), 4)
                                  if len(found) else None,
        "still_frequent_by_year1_support": bands,
        "crossed_1": len(flipped),
        "crossed_1_max_distance_from_1_in_year1": round(float((flipped.lift_year1 - 1).abs().max()), 4)
                                                  if len(flipped) else None,
    }
    return summary, table


def rank_correlation(x, y, decimals: int = 9) -> float:
    """Spearman's rank correlation: Pearson's correlation of the ranks (ties share the mean rank).

    pandas' method="spearman" needs scipy; this is the same number without it. Values are
    rounded first, so lifts equal in exact arithmetic but apart in the last floating-point
    digit tie, as they should.
    """
    return float(x.round(decimals).rank().corr(y.round(decimals).rank()))


def distinct_sets(rules, pairs_only: bool = False, by: str = "confidence"):
    """One rule per item set, the one highest on `by` (ties broken by the rule's text), sorted by lift.

    A pair's rules A->B and B->A share a lift by definition. With pairs_only, only pairs are
    merged and larger sets keep every rule, since their rules' lifts differ.
    """
    sets = [tuple(sorted(a + (c,))) for a, c in zip(rules.antecedent, rules.consequent)]
    keys = [s if len(s) == 2 or not pairs_only else (a, c) for s, a, c in zip(sets, rules.antecedent, rules.consequent)]
    keyed = rules.assign(_key=keys, _label=[label(a, c) for a, c in zip(rules.antecedent, rules.consequent)])
    best = keyed.sort_values([by, "_label"], ascending=[False, True]).drop_duplicates("_key")
    return best.sort_values(["lift", "_label"], ascending=[False, True]).drop(columns=["_key", "_label"])


def label(antecedent: Iterable[str], consequent: str) -> str:
    return f"{' + '.join(antecedent)} -> {consequent}"


def flat(rules):
    """Rules with readable text columns, for CSV."""
    out = rules.copy()
    out.insert(0, "rule", [label(a, c) for a, c in zip(out.antecedent, out.consequent)])
    out["antecedent"] = out["antecedent"].map(" + ".join)
    return out
