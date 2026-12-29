"""
Customer features as of a date, from purchases strictly before it (point in time).

Every Phase 2 model that describes or predicts customers reads these. as_of() drops every
purchase on or after the date before computing anything, so a feature cannot see the
period a model is scored on; a test checks that adding later purchases changes nothing.

One row per customer with at least one purchase before the date:

  recency_days      days from the last purchase day to the date (1 = bought the day before)
  tenure_days       days from the first purchase day to the date
  frequency         distinct purchase days
  days_30, days_90  distinct purchase days in the 30 and 90 days before the date
  days_per_month    purchase days per 30 days of tenure
  units             items bought (the sum of quantity)
  monetary          revenue (H&M's scaled prices)
  revenue_90        revenue in the 90 days before the date
  avg_day_value     revenue per purchase day
  avg_unit_price    revenue per item
  channel_2_share   share of items bought in sales channel 2. H&M does not say which
                    channel is online; channel 2 carried over 99.9 % of revenue while the
                    stores were shut in spring 2020 (Phase 1), so it is very likely online.
  share_<group>     share of items from each index group (Ladieswear, Menswear,
                    Baby/Children, Sport, Divided): the customer's category mix

The customers table is left out on purpose. It is one snapshot taken at the end of the
data, so its club status and "active" flag may already reflect what a model is asked to
predict.
"""

from __future__ import annotations

from datetime import date
from typing import Dict, List

INDEX_GROUPS: Dict[str, str] = {   # H&M index_group_name -> feature suffix
    "Ladieswear": "ladieswear",
    "Menswear": "menswear",
    "Baby/Children": "baby_children",
    "Sport": "sport",
    "Divided": "divided",
}
COUNTS: List[str] = ["recency_days", "tenure_days", "frequency", "days_30", "days_90", "units"]
MONEY: List[str] = ["monetary", "revenue_90", "avg_day_value", "avg_unit_price"]
RATES: List[str] = ["days_per_month", "channel_2_share"] + [f"share_{s}" for s in INDEX_GROUPS.values()]
FEATURES: List[str] = COUNTS + MONEY + RATES


def as_of(tx, articles, day: date):
    """Features for every customer who bought before `day`, from those purchases only."""
    from pyspark.sql import functions as F

    past = tx.where(F.col("purchase_date") < F.lit(day))
    groups = articles.select("article_id", "index_group_name")
    lines = past.join(F.broadcast(groups), "article_id", "left")
    ago = F.datediff(F.lit(day), F.col("purchase_date"))   # 1 = the day before
    units_if = lambda cond: F.sum(F.when(cond, F.col("quantity")).otherwise(F.lit(0)))  # noqa: E731

    per_customer = lines.groupBy("customer_id").agg(
        F.datediff(F.lit(day), F.max("purchase_date")).alias("recency_days"),
        F.datediff(F.lit(day), F.min("purchase_date")).alias("tenure_days"),
        F.countDistinct("purchase_date").alias("frequency"),
        F.countDistinct(F.when(ago <= 30, F.col("purchase_date"))).alias("days_30"),
        F.countDistinct(F.when(ago <= 90, F.col("purchase_date"))).alias("days_90"),
        F.sum("quantity").alias("units"),
        F.sum("revenue").alias("monetary"),
        F.sum(F.when(ago <= 90, F.col("revenue")).otherwise(F.lit(0.0))).alias("revenue_90"),
        units_if(F.col("sales_channel_id") == 2).alias("_units_channel_2"),
        *[units_if(F.col("index_group_name") == name).alias(f"_units_{suffix}")
          for name, suffix in INDEX_GROUPS.items()],
    )
    units = F.col("units").cast("double")
    return per_customer.select(
        "customer_id",
        *[F.col(c).cast("int").alias(c) for c in COUNTS],
        F.col("monetary"),
        F.col("revenue_90"),
        (F.col("monetary") / F.col("frequency")).alias("avg_day_value"),
        (F.col("monetary") / units).alias("avg_unit_price"),
        (F.lit(30.0) * F.col("frequency") / F.col("tenure_days")).alias("days_per_month"),
        (F.col("_units_channel_2") / units).alias("channel_2_share"),
        *[(F.col(f"_units_{s}") / units).alias(f"share_{s}") for s in INDEX_GROUPS.values()],
    )


def labels(features, tx, window):
    """bought = 1 if the customer bought anything inside the window (start to end), else 0.

    Only customers in `features` are labelled: a customer with no history before the
    window has nothing to predict from.
    """
    from pyspark.sql import functions as F

    from retailpulse.split import scored

    buyers = scored(tx, window).select("customer_id").distinct().withColumn("bought", F.lit(1))
    return (features.select("customer_id").join(buyers, "customer_id", "left")
            .select("customer_id", F.coalesce("bought", F.lit(0)).cast("int").alias("bought")))
