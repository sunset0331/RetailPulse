"""
Profile the bronze transactions before any cleaning rule is written.

Everything the silver layer will decide is measured here first: the date range and
format, ids and their lengths, prices, sales channels, repeated identical lines, rows
whose customer or article is unknown, how often customers buy, and basket sizes.
"""

from __future__ import annotations

from typing import Dict


def transactions(spark, tx, customers, articles) -> Dict:
    from pyspark.sql import functions as F

    tx = tx.cache()
    out: Dict = {"rows": tx.count()}
    dates = tx.agg(F.min("t_dat").alias("first"), F.max("t_dat").alias("last"),
                   F.sum(F.when(~F.col("t_dat").rlike(r"^\d{4}-\d{2}-\d{2}$"), 1).otherwise(0)).alias("bad")).first()
    out["dates"] = {"first": dates["first"], "last": dates["last"], "not_yyyy_mm_dd": dates["bad"]}
    out["distinct"] = tx.agg(F.countDistinct("customer_id").alias("customers"),
                             F.countDistinct("article_id").alias("articles")).first().asDict()
    out["article_id_lengths"] = {str(r[0]): r[1] for r in tx.groupBy(F.length("article_id")).count().collect()}
    out["sales_channel"] = {str(r[0]): r[1] for r in tx.groupBy("sales_channel_id").count().collect()}
    price = tx.select(F.col("price").cast("double").alias("p"))
    q = price.approxQuantile("p", [0.0, 0.01, 0.5, 0.99, 1.0], 0.0001)
    out["price"] = {"min": q[0], "p01": q[1], "median": q[2], "p99": q[3], "max": q[4],
                    "null_or_unparsed": price.where(F.col("p").isNull()).count(),
                    "zero_or_negative": price.where(F.col("p") <= 0).count()}

    business = ["t_dat", "customer_id", "article_id", "price", "sales_channel_id"]
    lines = tx.groupBy(*business).count()
    out["identical_lines"] = {
        "distinct_lines": lines.count(),
        "rows_in_repeated_lines": lines.where("count > 1").agg(F.sum("count")).first()[0] or 0,
        "max_repeats": lines.agg(F.max("count")).first()[0],
    }
    out["unknown_keys"] = {
        "customer": tx.join(customers.select("customer_id"), "customer_id", "left_anti").count(),
        "article": tx.join(articles.select("article_id"), "article_id", "left_anti").count(),
    }
    per_customer = tx.groupBy("customer_id").agg(F.countDistinct("t_dat").alias("days"))
    out["customers_by_purchase_days"] = {
        "1": per_customer.where("days = 1").count(),
        "2-4": per_customer.where("days between 2 and 4").count(),
        "5+": per_customer.where("days >= 5").count(),
    }
    baskets = tx.groupBy("customer_id", "t_dat").agg(F.countDistinct("article_id").alias("items"))
    bq = baskets.approxQuantile("items", [0.5, 0.9, 0.99], 0.001)
    out["basket_distinct_articles"] = {"baskets": baskets.count(), "single_article": baskets.where("items = 1").count(),
                                       "median": bq[0], "p90": bq[1], "p99": bq[2]}
    out["rows_by_month"] = {r[0]: r[1] for r in tx.groupBy("year_month").count().orderBy("year_month").collect()}
    tx.unpersist()
    return out
