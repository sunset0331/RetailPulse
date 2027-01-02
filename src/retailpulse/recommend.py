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
                   (TF-IDF, then exact cosine by a sparse matrix product)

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


# ── ALS ──────────────────────────────────────────────────────────────────────

def als(history, customers: Iterable[str], window_start: date, days: int = 84, item_days: int = 14, rank: int = 64,
        reg: float = 0.05, alpha: float = 40.0, iters: int = 10, seed: int = 42) -> Dict[str, List[str]]:
    """Spark MLlib ALS on implicit feedback: a customer's confidence in an article grows with the units bought.

    Trained on the last `days` days of history. Candidates are the articles sold in the last
    `item_days` days (what is still on sale); each scored customer's factors are multiplied by
    theirs in NumPy blocks and the 12 highest kept. Customers who bought nothing in those
    `days` days have no factors and fall back to popularity.
    """
    import numpy as np
    from pyspark.ml.feature import StringIndexer
    from pyspark.ml.recommendation import ALS
    from pyspark.sql import functions as F

    inter = (recent(history, days, window_start).groupBy("customer_id", "article_id")
             .agg(F.sum("quantity").cast("float").alias("units")))
    users = StringIndexer(inputCol="customer_id", outputCol="u").fit(inter)
    items = StringIndexer(inputCol="article_id", outputCol="i").fit(inter)
    data = items.transform(users.transform(inter)).select(F.col("u").cast("int"), F.col("i").cast("int"), "units")
    model = ALS(rank=rank, regParam=reg, alpha=alpha, maxIter=iters, implicitPrefs=True, userCol="u", itemCol="i",
                ratingCol="units", coldStartStrategy="drop", seed=seed).fit(data)

    user_index = {c: i for i, c in enumerate(users.labelsArray[0])}
    item_index = {a: i for i, a in enumerate(items.labelsArray[0])}
    wanted = {user_index[c]: c for c in set(customers) if c in user_index}
    on_sale = {r.article_id for r in recent(history, item_days, window_start).select("article_id").distinct().collect()}
    candidates = {item_index[a]: a for a in on_sale if a in item_index}
    spark = history.sparkSession
    pick = lambda frame, ids: frame.join(F.broadcast(spark.createDataFrame([(int(i),) for i in ids], "id int")), "id")  # noqa: E731
    u_rows = pick(model.userFactors, wanted).collect()
    i_rows = pick(model.itemFactors, candidates).collect()
    if not u_rows or not i_rows:
        return {}
    U = np.array([r.features for r in u_rows], dtype=np.float32)
    V = np.array([r.features for r in i_rows], dtype=np.float32)
    u_names = [wanted[r.id] for r in u_rows]
    i_names = np.array([candidates[r.id] for r in i_rows])
    k = min(K, len(i_names))
    out = {}
    for start in range(0, len(U), 4096):
        s = U[start:start + 4096] @ V.T
        top = np.argpartition(-s, k - 1, axis=1)[:, :k]
        order = np.take_along_axis(top, np.argsort(-np.take_along_axis(s, top, axis=1), axis=1), axis=1)
        for name, row in zip(u_names[start:start + 4096], order):
            out[name] = list(i_names[row])
    return out


# ── similar text ─────────────────────────────────────────────────────────────

TEXT_COLUMNS = ("prod_name", "product_type_name", "colour_group_name", "graphical_appearance_name", "section_name",
                "detail_desc")


def similar_text(history, articles, customers: Iterable[str], window_start: date, recent_days: int = 28,
                 item_days: int = 14, neighbours: int = 20, min_cosine: float = 0.5) -> Dict[str, List[str]]:
    """Articles whose text reads like each customer's recent ones: TF-IDF, then exact cosine.

    Each article's name, type, colour, pattern, section and description become a TF-IDF
    vector (Spark ML) scaled to length 1. For every article a scored customer bought in their
    last `recent_days` days, its `neighbours` most similar articles among those sold in the
    last `item_days` days (cosine at least `min_cosine`) come from a sparse matrix product in
    blocks (SciPy). A candidate scores the sum of its cosines with the customer's articles;
    articles they already have are left out.

    Why not locality-sensitive hashing: the vectors have about 20 non-zero terms in 65,536
    dimensions, so random projections put almost every article within a few thousandths of
    the others, and Spark's bucketed random projection (which ORs its hash tables) cannot
    keep neighbours together without also pairing a large share of unrelated articles: the
    join turns into most of the cross product. The exact product over the ~50,000 articles
    involved takes seconds.
    """
    import numpy as np
    import pandas as pd
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import HashingTF, IDF, Normalizer, RegexTokenizer, StopWordsRemover
    from pyspark.sql import functions as F
    from scipy import sparse

    dims = 1 << 16
    text = articles.select("article_id", F.lower(F.concat_ws(" ", *[F.coalesce(F.col(c), F.lit("")) for c in TEXT_COLUMNS]))
                           .alias("text"))
    model = Pipeline(stages=[
        RegexTokenizer(inputCol="text", outputCol="words", pattern="[^a-z]+", minTokenLength=2),
        StopWordsRemover(inputCol="words", outputCol="terms"),
        HashingTF(inputCol="terms", outputCol="tf", numFeatures=dims),
        IDF(inputCol="tf", outputCol="tfidf", minDocFreq=2),
        Normalizer(inputCol="tfidf", outputCol="vec", p=2.0),
    ]).fit(text)

    mine = only(recent(history, recent_days, window_start), customers).select("customer_id", "article_id").distinct()
    sources = {r.article_id for r in mine.select("article_id").distinct().collect()}
    targets = {r.article_id for r in recent(history, item_days, window_start).select("article_id").distinct().collect()}
    if not sources or not targets:
        return {}
    wanted = articles.sparkSession.createDataFrame([(a,) for a in sorted(sources | targets)], "article_id string")
    rows = model.transform(text.join(F.broadcast(wanted), "article_id")).select("article_id", "vec").collect()
    vec = {r.article_id: r.vec for r in rows}

    def matrix(ids):
        data, ind, ptr = [], [], [0]
        for a in ids:
            v = vec[a]
            data.extend(v.values.tolist())
            ind.extend(v.indices.tolist())
            ptr.append(len(data))
        return sparse.csr_matrix((np.array(data, dtype=np.float32), np.array(ind), np.array(ptr)), shape=(len(ids), dims))

    src_ids = [a for a in sorted(sources) if a in vec]
    tgt_ids = np.array([a for a in sorted(targets) if a in vec])
    S, T = matrix(src_ids), matrix(list(tgt_ids)).T.tocsc()
    keep = min(neighbours, len(tgt_ids))
    pairs = []
    for start in range(0, len(src_ids), 2048):
        sims = (S[start:start + 2048] @ T).toarray()
        block = src_ids[start:start + 2048]
        for row, source in enumerate(block):
            s = sims[row]
            s[tgt_ids == source] = 0.0
            top = np.argpartition(-s, keep - 1)[:keep]
            for j in top[s[top] >= min_cosine]:
                pairs.append((source, tgt_ids[j], float(s[j])))
    if not pairs:
        return {}
    nearest = pd.DataFrame(pairs, columns=["source", "target", "cosine"])
    own = pd.DataFrame(mine.collect(), columns=["customer_id", "source"])
    scores = (own.merge(nearest, on="source").groupby(["customer_id", "target"], as_index=False)["cosine"].sum())
    owned = set(zip(own.customer_id, own.source))
    scores = scores[[(c, t) not in owned for c, t in zip(scores.customer_id, scores.target)]]
    scores = scores.sort_values(["customer_id", "cosine", "target"], ascending=[True, False, True])
    return {c: list(g.target.head(K)) for c, g in scores.groupby("customer_id", sort=False)}


# ── blend ────────────────────────────────────────────────────────────────────

def blend(lists: Mapping[str, Mapping[str, Sequence[str]]], weights: Mapping[str, float], customers: Iterable[str],
          fallback: Sequence[str], c: float = 10.0, k: int = K) -> Dict[str, List[str]]:
    """Weighted reciprocal-rank fusion: an article scores sum(weight / (rank + c)) over the models
    that list it for the customer; the 12 best are kept, then popularity fills any gap."""
    out = {}
    for cust in customers:
        score: Dict[str, float] = {}
        for model, w in weights.items():
            for rank, item in enumerate(lists.get(model, {}).get(cust, ()), start=1):
                score[item] = score.get(item, 0.0) + w / (rank + c)
        ranked = sorted(score, key=lambda item: (-score[item], item))
        out[cust] = fill(ranked, fallback, k)
    return out


def tune_blend(lists: Mapping[str, Mapping[str, Sequence[str]]], truth: Mapping[str, Sequence[str]],
               fallback: Sequence[str], grid: Sequence[float] = (0.0, 0.25, 0.5, 1.0, 2.0, 4.0),
               rounds: int = 2) -> Dict[str, float]:
    """Blend weights by coordinate search on one window: starting from equal weights, try each
    value of `grid` for one model at a time and keep the best MAP@12; repeat `rounds` times.
    Run on the tuning week only; the final week then uses the weights as found."""
    models = [m for m in lists if lists[m]]
    weights = {m: 1.0 for m in models}
    customers = list(truth)
    best = map_at_k(blend(lists, weights, customers, fallback), truth)
    for _ in range(rounds):
        for m in models:
            for w in grid:
                trial = {**weights, m: w}
                if not any(trial.values()):
                    continue
                score = map_at_k(blend(lists, trial, customers, fallback), truth)
                if score > best + 1e-9:
                    best, weights = score, trial
    return weights
