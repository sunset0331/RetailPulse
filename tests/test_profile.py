"""The transactions profile on a tiny bronze table with known answers."""

from retailpulse import bronze, profile
from fixtures import write_raw


def test_profile_counts_what_the_silver_rules_need(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "bronze"
    for name in ("transactions", "customers", "articles"):
        bronze.load(spark, str(raw), str(lake), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / n))  # noqa: E731
    p = profile.transactions(spark, read("transactions"), read("customers"), read("articles"))
    assert p["rows"] == 4 and p["dates"] == {"first": "2018-09-20", "last": "2018-11-15", "not_yyyy_mm_dd": 0}
    assert p["distinct"] == {"customers": 3, "articles": 2}
    assert p["article_id_lengths"] == {"10": 4}
    assert p["identical_lines"] == {"distinct_lines": 3, "rows_in_repeated_lines": 2, "max_repeats": 2}
    assert p["unknown_keys"] == {"customer": 0, "article": 0}
    assert p["customers_by_purchase_days"] == {"1": 3, "2-4": 0, "5+": 0}
    assert p["basket_distinct_articles"]["baskets"] == 3 and p["basket_distinct_articles"]["single_article"] == 3
    assert p["rows_by_month"] == {"2018-09": 2, "2018-10": 1, "2018-11": 1}
