"""
Big-data processing concepts, each measured on the silver tables.

On one machine Spark runs every task locally, so wall-clock differences understate what a
cluster would show. Each experiment therefore also records what does not depend on the
machine: the physical plan Spark chose, how many files or partitions it touched, and how
evenly rows spread across partitions.

  partition pruning  a filter on the partition column reads one month's files; the same
                     selectivity on another column reads them all
  broadcast join     the small table is copied to every task, so the big one is not shuffled
  skew and salting   a few best-selling articles make some shuffle partitions far larger
                     than others; a random salt splits each hot key across partitions
  AQE                adaptive query execution merges small shuffle partitions at run time
  caching            a reused intermediate result is kept in memory instead of recomputed
  MapReduce          the classic map and reduceByKey on an RDD, counting product types
                     bought together in a basket (one customer's purchases on one day)
"""

from __future__ import annotations

import time
from itertools import combinations
from operator import add
from typing import Dict, List


def _timed(action):
    start = time.time()
    value = action()
    return value, round(time.time() - start, 2)


def _plan(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def partition_pruning(spark, tx_path: str, month: str = "2019-06") -> Dict:
    from pyspark.sql import functions as F

    tx = spark.read.format("delta").load(tx_path)
    pruned = tx.where(F.col("year_month") == month)
    by_date = tx.where(F.date_format("purchase_date", "yyyy-MM") == month)  # same rows, not the partition column
    n1, t1 = _timed(pruned.count)
    n2, t2 = _timed(by_date.count)
    return {"month": month, "rows": n1, "same_rows_other_filter": n2 == n1,
            "files_read_with_partition_filter": len(pruned.inputFiles()),
            "files_read_without": len(by_date.inputFiles()),
            "seconds_with_partition_filter": t1, "seconds_without": t2,
            "partition_filter_in_plan": "PartitionFilters: [" in _plan(pruned)
                                        and "PartitionFilters: []" not in _plan(pruned)}


def broadcast_join(spark, tx, articles) -> Dict:
    from pyspark.sql import functions as F

    def revenue_by_group(df):
        return df.groupBy("index_group_name").agg(F.sum("revenue").alias("revenue"))

    out = {}
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # forbid broadcasting
    shuffled = revenue_by_group(tx.join(articles, "article_id"))
    rows, out["seconds_shuffle_join"] = _timed(shuffled.collect)
    out["plan_without_broadcast"] = "SortMergeJoin" if "SortMergeJoin" in _plan(shuffled) else "other"
    broadcast = revenue_by_group(tx.join(F.broadcast(articles), "article_id"))
    rows_b, out["seconds_broadcast_join"] = _timed(broadcast.collect)
    out["plan_with_broadcast"] = "BroadcastHashJoin" if "BroadcastHashJoin" in _plan(broadcast) else "other"
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    # Summing 28.8 million doubles in a different order changes the last digits, so compare
    # with a relative tolerance rather than exact decimals.
    a, b = dict(rows), dict(rows_b)
    out["same_result"] = a.keys() == b.keys() and all(abs(a[k] - b[k]) <= 1e-9 * max(abs(a[k]), 1.0) for k in a)
    out["max_relative_difference"] = max((abs(a[k] - b[k]) / max(abs(a[k]), 1e-12) for k in a if k in b), default=0.0)
    return out


def skew_and_salting(spark, tx, partitions: int = 64, salt: int = 16) -> Dict:
    """Rows per shuffle partition when lines are grouped by article, without and with a salt."""
    from pyspark.sql import functions as F

    def sizes(df) -> List[int]:
        return [r["count"] for r in df.groupBy(F.spark_partition_id().alias("p")).count().collect()]

    plain = sizes(tx.repartition(partitions, "article_id"))
    salted = sizes(tx.withColumn("salt", (F.rand(seed=0) * salt).cast("int")).repartition(partitions, "article_id", "salt"))
    top = tx.groupBy("article_id").count().orderBy(F.desc("count")).limit(1).first()

    def stats(xs):
        xs = sorted(xs)
        return {"max": xs[-1], "median": xs[len(xs) // 2], "max_over_median": round(xs[-1] / xs[len(xs) // 2], 2)}

    return {"partitions": partitions, "salt_values": salt, "top_article_lines": top["count"],
            "without_salt": stats(plain), "with_salt": stats(salted)}


def aqe_coalescing(spark, tx) -> Dict:
    from pyspark.sql import functions as F

    out = {}
    for enabled in ("false", "true"):
        spark.conf.set("spark.sql.adaptive.enabled", enabled)
        agg = tx.groupBy("sales_channel_id").agg(F.sum("revenue"))
        agg.collect()
        out[f"output_partitions_aqe_{'on' if enabled == 'true' else 'off'}"] = agg.rdd.getNumPartitions()
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    out["configured_shuffle_partitions"] = int(spark.conf.get("spark.sql.shuffle.partitions"))
    return out


def caching(spark, tx) -> Dict:
    from pyspark.sql import functions as F

    per_customer = tx.groupBy("customer_id").agg(F.sum("revenue").alias("revenue"), F.countDistinct("purchase_date").alias("days"))
    _, cold1 = _timed(lambda: per_customer.where("days >= 5").count())
    _, cold2 = _timed(lambda: per_customer.agg(F.avg("revenue")).collect())
    per_customer.cache().count()  # materialise once
    _, warm1 = _timed(lambda: per_customer.where("days >= 5").count())
    _, warm2 = _timed(lambda: per_customer.agg(F.avg("revenue")).collect())
    per_customer.unpersist()
    return {"seconds_two_queries_uncached": round(cold1 + cold2, 2), "seconds_two_queries_cached": round(warm1 + warm2, 2)}


def mapreduce_cooccurrence(spark, tx, articles, top: int = 25) -> Dict:
    """Count product types bought together with RDD map and reduceByKey (the MapReduce pattern)."""
    types = dict(articles.select("article_id", "product_type_name").rdd.map(tuple).collect())
    types_b = spark.sparkContext.broadcast(types)
    baskets = (tx.select("customer_id", "purchase_date", "article_id").rdd
               .map(lambda r: ((r[0], r[1]), types_b.value.get(r[2], "Unknown")))      # map: basket -> type
               .groupByKey()
               .mapValues(lambda ts: sorted(set(ts))))                              # one set of types per basket
    baskets.cache()
    n_baskets = baskets.count()
    singles = baskets.flatMap(lambda kv: [(t, 1) for t in kv[1]]).reduceByKey(add)
    pairs = baskets.flatMap(lambda kv: [(p, 1) for p in combinations(kv[1], 2)]).reduceByKey(add)  # map, then reduce
    single_counts = dict(singles.collect())
    top_pairs = pairs.takeOrdered(top, key=lambda kv: -kv[1])
    rows = []
    for (a, b), n in top_pairs:
        support = n / n_baskets
        lift = support / ((single_counts[a] / n_baskets) * (single_counts[b] / n_baskets))
        rows.append({"type_a": a, "type_b": b, "baskets": n, "support": round(support, 5),
                     "confidence_a_to_b": round(n / single_counts[a], 4), "lift": round(lift, 2)})
    baskets.unpersist()
    return {"baskets": n_baskets, "product_types": len(single_counts), "distinct_pairs": pairs.count(), "top_pairs": rows}
