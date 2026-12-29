"""
Customer segments two ways, on the same customers and the same history.

RFM rules
  Phase 1's dbt model (warehouse/models/marts/customer_rfm.sql), rebuilt in Spark:
  recency, frequency and revenue scored 1 to 5 by quintile, using the percent rank so
  that tied customers share a score, and six named segments read off the recency and
  frequency scores. Its segment counts must equal the dbt model's exactly: two
  implementations of the same rules, as Part 1 did with FP-Growth and MapReduce.

K-means
  Clusters on point-in-time features (features.as_of the day after the last day, so all
  history): log recency, log frequency, log revenue, the channel 2 share and the category
  mix, each standardised so no feature dominates by its units. The number of clusters is
  the one with the best silhouette from 3 to 8; fewer than 3 segments give a marketing
  team nothing to act on.

  silhouette  for each customer, how much closer it is to its own cluster than to the
              nearest other one, from -1 to 1, averaged (Spark's, on squared Euclidean
              distance)

Each cluster is then profiled and set against the RFM segments. The adjusted Rand index
measures how far the two groupings agree: 0 is no more than chance, 1 is the same
grouping. Clusters are numbered by their share of revenue, largest first, so the numbers
do not depend on K-means' arbitrary labels.
"""

from __future__ import annotations

from math import comb
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from retailpulse import features

SEGMENTS = ["Champions", "Loyal", "New or promising", "Need attention", "At risk", "Hibernating"]
K_RANGE = range(3, 9)
SEED = 42
SHARES: List[str] = ["channel_2_share"] + [f"share_{s}" for s in features.INDEX_GROUPS.values()]
INPUTS: List[str] = ["log_recency", "log_frequency", "log_monetary"] + SHARES


def _quintile(column: str):
    """dbt's quintile macro: least(5, 1 + floor(percent_rank * 5)), lowest values scoring 1."""
    from pyspark.sql import Window, functions as F

    rank = F.percent_rank().over(Window.orderBy(column))
    return F.least(F.lit(5), F.lit(1) + F.floor(rank * 5)).cast("int")


def rfm(feats):
    """RFM scores and segment per customer, by the dbt model's rules.

    Recency is counted to the day after the last purchase day here and to the last day in
    dbt; adding the same day to everyone leaves every rank, so every score, unchanged.
    """
    from pyspark.sql import functions as F

    scored = feats.select("customer_id", "recency_days", "frequency", "monetary").select(
        "*",
        (F.lit(6) - _quintile("recency_days")).alias("r_score"),
        _quintile("frequency").alias("f_score"),
        _quintile("monetary").alias("m_score"),
    )
    r, f = F.col("r_score"), F.col("f_score")
    segment = (F.when((r >= 4) & (f >= 4), "Champions")
               .when((r >= 3) & (f >= 3), "Loyal")
               .when((r >= 4) & (f <= 2), "New or promising")
               .when((r == 3) & (f <= 2), "Need attention")
               .when((r <= 2) & (f >= 3), "At risk")
               .otherwise("Hibernating"))
    return scored.withColumn("segment", segment)


def rfm_check(segment_counts: Dict[str, int], dbt_csv: Path) -> Optional[dict]:
    """Segment counts against Phase 1's dbt results (business_rfm_segments.csv); None if absent."""
    if not dbt_csv.exists():
        return None
    import pandas as pd

    dbt = pd.read_csv(dbt_csv).set_index("segment")["customers"].to_dict()
    rows = [{"segment": s, "spark": int(segment_counts.get(s, 0)), "dbt": int(dbt.get(s, 0))} for s in SEGMENTS]
    return {"segments": rows, "all_equal": all(r["spark"] == r["dbt"] for r in rows)}


def inputs(feats):
    """K-means inputs before scaling: logs of the skewed RFM measures, shares as they are."""
    from pyspark.sql import functions as F

    return feats.select(
        "customer_id",
        F.log1p("recency_days").alias("log_recency"),
        F.log1p("frequency").alias("log_frequency"),
        F.log(F.greatest(F.col("monetary"), F.lit(1e-6))).alias("log_monetary"),
        *SHARES,
    )


def kmeans(feats, k_range=K_RANGE, seed: int = SEED, columns: List[str] = INPUTS) -> Tuple[int, Dict[int, float], object]:
    """Fit K-means for each k, keep the best silhouette. Returns (k, {k: silhouette}, assigned).

    `assigned` is customer_id plus the cluster (0-based, K-means' own numbering) and the
    scaled inputs; `feats` may be any frame holding customer_id and `columns`.
    """
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import ClusteringEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    raw = VectorAssembler(inputCols=columns, outputCol="raw").transform(feats.select("customer_id", *columns))
    scaled = StandardScaler(inputCol="raw", outputCol="x", withMean=True, withStd=True).fit(raw).transform(raw)
    scaled = scaled.select("customer_id", "x").cache()
    evaluator = ClusteringEvaluator(featuresCol="x", predictionCol="cluster", metricName="silhouette")
    silhouettes, best = {}, None
    for k in k_range:
        model = KMeans(k=k, seed=seed, featuresCol="x", predictionCol="cluster", maxIter=50).fit(scaled)
        assigned = model.transform(scaled)
        silhouettes[k] = round(float(evaluator.evaluate(assigned)), 4)
        if best is None or silhouettes[k] > silhouettes[best[0]]:
            best = (k, assigned)
    return best[0], silhouettes, best[1]


def numbered(assigned, feats):
    """Clusters renumbered 1..k by share of revenue, largest first."""
    from pyspark.sql import Window, functions as F

    revenue = (assigned.select("customer_id", "cluster").join(feats.select("customer_id", "monetary"), "customer_id")
               .groupBy("cluster").agg(F.sum("monetary").alias("revenue")))
    order = revenue.select("cluster", F.row_number().over(Window.orderBy(F.desc("revenue"), "cluster")).alias("segment"))
    return assigned.select("customer_id", "cluster").join(order, "cluster").select("customer_id", "segment")


def profile(segments, feats) -> "pd.DataFrame":  # noqa: F821
    """One row per cluster: size, share of customers and revenue, typical RFM, category mix."""
    from pyspark.sql import functions as F

    joined = segments.join(feats, "customer_id")
    totals = joined.agg(F.count(F.lit(1)).alias("n"), F.sum("monetary").alias("revenue")).first()
    median = lambda c: F.percentile_approx(c, 0.5).alias(f"median_{c}")  # noqa: E731
    table = joined.groupBy("segment").agg(
        F.count(F.lit(1)).alias("customers"),
        (F.count(F.lit(1)) / F.lit(totals["n"])).alias("share_of_customers"),
        (F.sum("monetary") / F.lit(totals["revenue"])).alias("share_of_revenue"),
        median("recency_days"), median("frequency"),
        F.mean("monetary").alias("mean_monetary"),
        *[F.mean(c).alias(f"mean_{c}") for c in SHARES],
    ).orderBy("segment").toPandas()
    return table.round(4)


def crosstab(segments, rfm_df) -> "pd.DataFrame":  # noqa: F821
    """Customers in each K-means cluster (rows) by RFM segment (columns)."""
    from pyspark.sql import functions as F

    counts = (segments.join(rfm_df.select("customer_id", F.col("segment").alias("rfm_segment")), "customer_id")
              .groupBy("segment", "rfm_segment").count().toPandas())
    table = counts.pivot(index="segment", columns="rfm_segment", values="count").fillna(0).astype(int)
    return table.reindex(columns=[s for s in SEGMENTS if s in table.columns]).sort_index()


def adjusted_rand(table) -> float:
    """Adjusted Rand index from a contingency table (rows: one grouping, columns: the other)."""
    cells = [int(v) for v in table.to_numpy().ravel()]
    rows = [int(v) for v in table.sum(axis=1)]
    cols = [int(v) for v in table.sum(axis=0)]
    n = sum(cells)
    index = sum(comb(v, 2) for v in cells)
    a, b = sum(comb(v, 2) for v in rows), sum(comb(v, 2) for v in cols)
    expected = a * b / comb(n, 2)
    top = (a + b) / 2
    return 1.0 if top == expected else (index - expected) / (top - expected)
