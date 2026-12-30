"""
Recommend 12 articles per customer for a week, scored with MAP@12, the competition's metric.

A window (split.recommender_windows) has a history, the purchases before its first day,
and a truth, the articles each customer bought inside it. Every model learns from the
history only and is scored on the customers who bought in the window, as the
competition's metric is.

  AP@12   for one customer: walk down their 12 predictions; at each hit, take the share of
          hits so far among the predictions so far; sum, then divide by the number of
          articles they bought (at most 12)
  MAP@12  the mean of AP@12 over the customers scored

Customers are split by their history, because a model that knows nothing about a new
customer can only fall back on what is popular:

  active  bought in the 4 weeks before the window
  lapsed  bought before, but not in those 4 weeks
  new     never bought before the window

Models, each alone, then blended (blend()):

  popularity       the articles sold most in the last week of the history, for everyone
  repurchase       the customer's own articles from their recent weeks, most recent first
  bought_together  articles that share customer-day baskets with the customer's recent ones
  als              Spark MLlib ALS on implicit feedback (how many units each customer bought)
  similar_text     articles whose name and description read like the customer's recent ones
                   (TF-IDF, neighbours found with locality-sensitive hashing)

Each list is filled up to 12 with the popularity list, so every model makes a full guess
for every customer and the scores compare like with like.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Dict, Iterable, List, Mapping, Sequence

K = 12
ACTIVE_DAYS = 28
GROUPS = ("active", "lapsed", "new")


# ── metric ───────────────────────────────────────────────────────────────────

def ap_at_k(predicted: Sequence[str], truth: Iterable[str], k: int = K) -> float:
    """AP@k for one customer. Repeated predictions count once, at their first place."""
    truth = set(truth)
    if not truth:
        return 0.0
    hits, total, seen = 0, 0.0, set()
    for i, item in enumerate(predicted[:k], start=1):
        if item in truth and item not in seen:
            hits += 1
            total += hits / i
        seen.add(item)
    return total / min(len(truth), k)


def map_at_k(predictions: Mapping[str, Sequence[str]], truth: Mapping[str, Iterable[str]], k: int = K) -> float:
    """Mean AP@k over the customers in `truth` (a customer with no prediction scores 0)."""
    if not truth:
        return 0.0
    return sum(ap_at_k(predictions.get(c, ()), items, k) for c, items in truth.items()) / len(truth)


# ── window data ──────────────────────────────────────────────────────────────

def truth_of(tx, window) -> Dict[str, List[str]]:
    """Articles each customer bought inside the window."""
    from pyspark.sql import functions as F

    from retailpulse.split import scored

    rows = scored(tx, window).groupBy("customer_id").agg(F.collect_set("article_id").alias("items")).collect()
    return {r.customer_id: sorted(r.items) for r in rows}


def groups_of(history, customers: Iterable[str], window_start: date) -> Dict[str, str]:
    """active / lapsed / new for each customer, from the history alone."""
    from pyspark.sql import functions as F

    last = {r.customer_id: r.last for r in
            history.groupBy("customer_id").agg(F.max("purchase_date").alias("last")).collect()}
    cut = window_start - timedelta(days=ACTIVE_DAYS)
    return {c: ("new" if c not in last else "active" if last[c] >= cut else "lapsed") for c in customers}


def recent(history, days: int, window_start: date):
    """History lines from the last `days` days before the window."""
    from pyspark.sql import functions as F

    return history.where(F.col("purchase_date") >= F.lit(window_start - timedelta(days=days)))


# ── simple models ────────────────────────────────────────────────────────────

def popular(history, window_start: date, days: int = 7, n: int = K) -> List[str]:
    """The n articles with the most units sold in the last `days` days of the history."""
    from pyspark.sql import functions as F

    rows = (recent(history, days, window_start).groupBy("article_id").agg(F.sum("quantity").alias("units"))
            .orderBy(F.desc("units"), "article_id").limit(n).collect())
    return [r.article_id for r in rows]


def fill(items: Sequence[str], fallback: Sequence[str], k: int = K) -> List[str]:
    """items, then fallback, without repeats, cut to k."""
    out, seen = [], set()
    for item in list(items) + list(fallback):
        if item not in seen:
            out.append(item)
            seen.add(item)
        if len(out) == k:
            break
    return out


def only(df, customers: Iterable[str]):
    """Rows of `df` for the given customers (a broadcast semi-join: the scored customers are few)."""
    from pyspark.sql import functions as F

    wanted = df.sparkSession.createDataFrame([(c,) for c in sorted(set(customers))], "customer_id string")
    return df.join(F.broadcast(wanted), "customer_id", "left_semi")


def repurchase(history, customers: Iterable[str], window_start: date, days: int = 28) -> Dict[str, List[str]]:
    """Each customer's articles from their last `days` days, most recently bought first."""
    from pyspark.sql import functions as F

    per = (only(recent(history, days, window_start), customers).groupBy("customer_id", "article_id")
           .agg(F.max("purchase_date").alias("last"), F.sum("quantity").alias("units")))
    scores = per.select("customer_id", F.col("article_id").alias("target"),
                        (F.datediff("last", F.lit(date(2000, 1, 1))) * 1000 + F.col("units")).alias("score"))
    return _top(scores, customers)


def bought_together(history, customers: Iterable[str], window_start: date, pair_days: int = 56,
                    recent_days: int = 28, min_pairs: int = 2) -> Dict[str, List[str]]:
    """Articles that share customer-day baskets with each customer's recent articles.

    Pair counts come from the last `pair_days` days (a basket is one customer's purchases
    on one day, as in Part 1); a candidate scores the sum of its counts with the customer's
    articles from their last `recent_days` days. Articles the customer already has are left
    out: repurchase covers those.
    """
    from pyspark.sql import functions as F

    baskets = recent(history, pair_days, window_start).select("customer_id", "purchase_date", "article_id").distinct()
    a, b = baskets.alias("a"), baskets.alias("b")
    pairs = (a.join(b, (F.col("a.customer_id") == F.col("b.customer_id"))
                    & (F.col("a.purchase_date") == F.col("b.purchase_date"))
                    & (F.col("a.article_id") != F.col("b.article_id")))
             .groupBy(F.col("a.article_id").alias("source"), F.col("b.article_id").alias("target"))
             .agg(F.count(F.lit(1)).alias("pairs")).where(F.col("pairs") >= min_pairs))
    mine = only(recent(history, recent_days, window_start), customers).select(
        "customer_id", F.col("article_id").alias("source")).distinct()
    owned = mine.select("customer_id", F.col("source").alias("target"))
    scores = (mine.join(pairs, "source").groupBy("customer_id", "target").agg(F.sum("pairs").alias("score"))
              .join(owned, ["customer_id", "target"], "left_anti"))
    return _top(scores, customers)


def _top(scores, customers: Iterable[str], k: int = K) -> Dict[str, List[str]]:
    """customer -> their k highest-scoring targets, from a frame of (customer_id, target, score)."""
    from pyspark.sql import Window, functions as F

    rank = F.row_number().over(Window.partitionBy("customer_id").orderBy(F.desc("score"), "target"))
    rows = only(scores, customers).withColumn("r", rank).where(F.col("r") <= k).orderBy("customer_id", "r").collect()
    out: Dict[str, List[str]] = {}
    for r in rows:
        out.setdefault(r.customer_id, []).append(r.target)
    return out


def evaluate(predictions: Mapping[str, Sequence[str]], truth: Mapping[str, Sequence[str]],
             groups: Mapping[str, str], fallback: Sequence[str]) -> Dict:
    """MAP@12 overall and by customer group, every list filled with the fallback to 12."""
    full = {c: fill(predictions.get(c, ()), fallback) for c in truth}
    out = {"customers": len(truth), "map12": round(map_at_k(full, truth), 5), "by_group": {}}
    for g in GROUPS:
        sub = {c: items for c, items in truth.items() if groups.get(c) == g}
        out["by_group"][g] = {"customers": len(sub), "map12": round(map_at_k(full, sub), 5) if sub else None}
    return out
