"""Measure the big-data and Delta Lake concepts on the lakehouse tables.

Usage (from the repo root, after scripts/run_silver.py):
    python scripts/run_concepts.py --lake <lakehouse folder> --out <results folder>

Writes <out>/concepts.json and <out>/cooccurrence_top_pairs.csv. Demonstration tables go
to <lake>/demo; the OPTIMIZE step rewrites silver transactions in place, so run it last.
"""

import argparse
import csv
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from retailpulse import concepts, delta_features  # noqa: E402
from retailpulse.spark import session  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="4g")
    args = parser.parse_args()

    from pyspark.sql import functions as F

    spark = session("retailpulse-concepts", memory=args.memory)
    lake = args.lake
    tx_path = f"{lake}/silver/transactions"
    tx = spark.read.format("delta").load(tx_path)
    articles = spark.read.format("delta").load(f"{lake}/silver/articles")
    customers = spark.read.format("delta").load(f"{lake}/silver/customers")
    bronze_tx = spark.read.format("delta").load(f"{lake}/bronze/transactions")
    result, seconds = {}, {}

    def step(name, fn):
        start = time.time()
        result[name] = fn()
        seconds[name] = round(time.time() - start, 1)
        print(f"{name}: {json.dumps(result[name], default=str)[:600]}", flush=True)

    first_month = tx.agg(F.min("year_month")).first()[0]
    months = [r.year_month for r in tx.select("year_month").distinct().orderBy("year_month").limit(3).collect()]
    step("partition_pruning", lambda: concepts.partition_pruning(spark, tx_path, month=months[-1]))
    step("broadcast_join", lambda: concepts.broadcast_join(spark, tx, articles))
    step("skew_and_salting", lambda: concepts.skew_and_salting(spark, tx))
    step("aqe_coalescing", lambda: concepts.aqe_coalescing(spark, tx))
    step("caching", lambda: concepts.caching(spark, tx))
    step("mapreduce_cooccurrence", lambda: concepts.mapreduce_cooccurrence(spark, tx, articles))

    step("delta_incremental_replay", lambda: delta_features.incremental_replay(
        spark, bronze_tx, f"{lake}/demo/replay/transactions", months, reload=months[1] if len(months) > 1 else first_month))
    step("delta_schema", lambda: delta_features.schema_enforcement_and_evolution(spark, customers, f"{lake}/demo/evolve"))

    copy = f"{lake}/demo/customers"
    customers.write.format("delta").mode("overwrite").save(copy)
    some = customers.orderBy("customer_id").limit(1000).withColumn("club_member_status", F.lit("LEFT CLUB"))
    new = customers.orderBy("customer_id").limit(10).withColumn("customer_id", F.sha2(F.concat(F.col("customer_id"), F.lit("new")), 256))
    step("delta_merge", lambda: delta_features.merge_upsert(spark, copy, some.unionByName(new)))

    busiest = tx.groupBy("customer_id").count().orderBy(F.desc("count")).first().customer_id
    step("delta_optimize_zorder", lambda: delta_features.optimize_zorder(spark, tx_path, "customer_id", busiest))

    top_pairs = result["mapreduce_cooccurrence"].pop("top_pairs")
    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "cooccurrence_top_pairs.csv", "w", newline="") as f:
        if top_pairs:
            w = csv.DictWriter(f, fieldnames=list(top_pairs[0]))
            w.writeheader()
            w.writerows(top_pairs)
    result["seconds"] = seconds
    (args.out / "concepts.json").write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps(result, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
