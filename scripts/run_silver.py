"""Clean the bronze tables into silver Delta tables, and profile what the rules did.

Usage (from the repo root, after scripts/run_bronze.py):
    python scripts/run_silver.py --lake <lakehouse folder> --out <results folder>

Writes <lake>/silver/{customers,articles,transactions} and <out>/silver_profile.json:
row counts in and out, the reconciliation of quantities against bronze rows, the
quantity distribution (to choose the bulk-line rule from data), revenue, and the
placeholder postcodes found.
"""

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from retailpulse import silver  # noqa: E402
from retailpulse.spark import session  # noqa: E402


def write(df, path: str, partition: str = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    (w.partitionBy(partition) if partition else w).save(path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="4g")
    args = parser.parse_args()

    from pyspark.sql import functions as F

    spark = session("retailpulse-silver", memory=args.memory)
    bronze = {n: spark.read.format("delta").load(f"{args.lake}/bronze/{n}") for n in ("customers", "articles", "transactions")}
    seconds = {}

    start = time.time()
    placeholders = silver.placeholder_postcodes(bronze["customers"])
    write(silver.customers(bronze["customers"], placeholders), f"{args.lake}/silver/customers")
    write(silver.articles(bronze["articles"]), f"{args.lake}/silver/articles")
    seconds["customers_articles"] = round(time.time() - start, 1)
    start = time.time()
    write(silver.transactions(bronze["transactions"]), f"{args.lake}/silver/transactions", "year_month")
    seconds["transactions"] = round(time.time() - start, 1)

    tx = spark.read.format("delta").load(f"{args.lake}/silver/transactions")
    cust = spark.read.format("delta").load(f"{args.lake}/silver/customers")
    totals = tx.agg(F.count(F.lit(1)).alias("lines"), F.sum("quantity").alias("units"), F.sum("revenue").alias("revenue"),
                    F.max("quantity").alias("max_quantity")).first()
    bronze_rows = bronze["transactions"].count()
    by_quantity = {r.quantity: r["count"] for r in tx.groupBy("quantity").count().collect()}
    q = tx.approxQuantile("quantity", [0.99, 0.999, 0.9999], 0.0)
    result = {
        "rows": {"bronze_transactions": bronze_rows, "silver_lines": totals.lines, "silver_units": totals.units,
                 "units_reconcile_with_bronze": totals.units == bronze_rows,
                 "customers": cust.count(), "articles": spark.read.format("delta").load(f"{args.lake}/silver/articles").count()},
        "quantity": {"lines_by_quantity_1_to_10": {str(k): by_quantity.get(k, 0) for k in range(1, 11)},
                     "lines_over_10": sum(v for k, v in by_quantity.items() if k > 10),
                     "lines_20_or_more": sum(v for k, v in by_quantity.items() if k >= 20),
                     "lines_50_or_more": sum(v for k, v in by_quantity.items() if k >= 50),
                     "p99": q[0], "p999": q[1], "p9999": q[2], "max": totals.max_quantity},
        "revenue_total": totals.revenue,
        "lines_by_channel": {str(r.sales_channel_id): r["count"] for r in tx.groupBy("sales_channel_id").count().collect()},
        "placeholder_postcodes": {"codes": len(placeholders),
                                  "customers": cust.where(~F.col("postal_code_known")).count()},
        "seconds": seconds,
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "silver_profile.json").write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps(result, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
