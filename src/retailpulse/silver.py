"""
Silver layer: typed, cleaned and conformed tables, with every rule written down.

The rules come from profiling the real files (README, "Data"):

customers
  - FN and Active hold "1.0" or nothing: booleans, missing = False.
  - club_member_status and fashion_news_frequency: upper case; missing = "UNKNOWN".
  - age: integer, missing kept as null; age_band groups it ("UNKNOWN" when missing).
  - postal_code: a code shared by a large share of customers is a placeholder for
    "unknown", not a place (one code covers 8.8 % of customers; the next 0.019 %).
    Such codes become null, and postal_code_known records it.

articles
  - article_id (10 characters) and product_code (7) stay strings: they have leading zeros.
  - Hierarchy and colour codes become integers. Code -1 means "Unknown" in the source
    (121 articles have no product type); it is kept as an explicit unknown member, the
    Kimball practice, so no article drops out of a join.
  - Names are keyed by their codes: 22 department names are used by several department
    numbers, so a name alone does not identify a department.
  - detail_desc: missing for 416 articles; has_description records it.
"""

from __future__ import annotations

from typing import Iterable, List

AGE_BANDS = ((16, 24), (25, 34), (35, 44), (45, 54), (55, 64), (65, 120))

ARTICLE_INT_CODES = ("product_type_no", "graphical_appearance_no", "colour_group_code", "perceived_colour_value_id",
                     "perceived_colour_master_id", "department_no", "index_group_no", "section_no", "garment_group_no")
ARTICLE_NAMES = ("prod_name", "product_type_name", "product_group_name", "graphical_appearance_name",
                 "colour_group_name", "perceived_colour_value_name", "perceived_colour_master_name",
                 "department_name", "index_name", "index_group_name", "section_name", "garment_group_name")


def placeholder_postcodes(customers, min_share: float = 0.005) -> List[str]:
    """Postal codes shared by more than `min_share` of customers: placeholders, not places."""
    from pyspark.sql import functions as F

    total = customers.count()
    rows = (customers.groupBy("postal_code").count()
            .where(F.col("count") > min_share * total).collect())
    return sorted(r.postal_code for r in rows if r.postal_code is not None)


def customers(bronze, placeholders: Iterable[str]):
    from pyspark.sql import functions as F

    age = F.col("age").cast("double").cast("int")
    band = F.when(age.isNull(), F.lit("UNKNOWN"))
    for lo, hi in AGE_BANDS:
        band = band.when(age.between(lo, hi), F.lit(f"{lo}-{hi}" if hi < 120 else f"{lo}+"))
    placeholders = list(placeholders)
    known = F.col("postal_code").isNotNull() & ~F.col("postal_code").isin(placeholders)
    return bronze.select(
        "customer_id",
        (F.col("FN") == "1.0").alias("fn_subscribed").cast("boolean"),
        (F.col("Active") == "1.0").alias("is_active").cast("boolean"),
        F.coalesce(F.upper("club_member_status"), F.lit("UNKNOWN")).alias("club_member_status"),
        F.coalesce(F.upper("fashion_news_frequency"), F.lit("UNKNOWN")).alias("fashion_news_frequency"),
        age.alias("age"),
        band.otherwise(F.lit("UNKNOWN")).alias("age_band"),
        F.when(known, F.col("postal_code")).alias("postal_code"),
        known.alias("postal_code_known"),
    ).fillna({"fn_subscribed": False, "is_active": False})


def articles(bronze):
    from pyspark.sql import functions as F

    cols = [F.col("article_id"), F.col("product_code")]
    cols += [F.col(c).cast("int").alias(c) for c in ARTICLE_INT_CODES]
    cols += [F.trim(F.col(c)).alias(c) for c in ARTICLE_NAMES]
    cols += [F.col("index_code"), F.col("detail_desc"), F.col("detail_desc").isNotNull().alias("has_description")]
    return bronze.select(*cols)
