"""Point-in-time customer features: hand-counted values, nothing from on or after the date, and labels."""

from datetime import date

import pytest

from retailpulse import features
from retailpulse.split import Window

AS_OF = date(2020, 1, 31)
SCHEMA = "purchase_date date, customer_id string, article_id string, sales_channel_id int, quantity int, revenue double"
HISTORY = [
    (date(2019, 9, 1), "c1", "sport", 2, 1, 0.02),        # 152 days before: outside the 30 and 90 days
    (date(2020, 1, 1), "c1", "ladies", 2, 2, 0.10),       # 30 days before: inside both
    (date(2020, 1, 20), "c1", "mens", 1, 1, 0.05),
    (date(2020, 1, 20), "c1", "ladies", 2, 1, 0.05),      # same day: one purchase day
    (date(2020, 1, 30), "c3", "not_in_articles", 1, 1, 0.03),
]
LATER = [
    (date(2020, 1, 31), "c1", "mens", 1, 5, 9.0),         # on the date itself: not history
    (date(2020, 2, 5), "c1", "ladies", 2, 1, 0.04),
    (date(2020, 2, 1), "c2", "ladies", 2, 1, 0.04),       # a customer with no history
]


def _articles(spark):
    return spark.createDataFrame([("ladies", "Ladieswear"), ("mens", "Menswear"), ("sport", "Sport")],
                                 "article_id string, index_group_name string")


def _rows(df):
    return {r.customer_id: r.asDict() for r in df.collect()}


def test_values_match_a_hand_count(spark):
    tx = spark.createDataFrame(HISTORY + LATER, SCHEMA)
    got = _rows(features.as_of(tx, _articles(spark), AS_OF))
    assert set(got) == {"c1", "c3"}
    c1 = got["c1"]
    assert {k: c1[k] for k in features.COUNTS} == {
        "recency_days": 11, "tenure_days": 152, "frequency": 3, "days_30": 2, "days_90": 2, "units": 5}
    assert c1["monetary"] == pytest.approx(0.22) and c1["revenue_90"] == pytest.approx(0.20)
    assert c1["avg_day_value"] == pytest.approx(0.22 / 3) and c1["avg_unit_price"] == pytest.approx(0.22 / 5)
    assert c1["days_per_month"] == pytest.approx(30 * 3 / 152)
    assert c1["channel_2_share"] == pytest.approx(4 / 5)
    assert (c1["share_ladieswear"], c1["share_menswear"], c1["share_sport"]) == pytest.approx((3 / 5, 1 / 5, 1 / 5))
    assert c1["share_divided"] == 0 and c1["share_baby_children"] == 0

    c3 = got["c3"]   # bought the day before, an article with no index group
    assert (c3["recency_days"], c3["tenure_days"], c3["frequency"], c3["days_per_month"]) == (1, 1, 1, 30.0)
    assert c3["channel_2_share"] == 0 and all(c3[f"share_{s}"] == 0 for s in features.INDEX_GROUPS.values())
    assert list(features.as_of(tx, _articles(spark), AS_OF).columns) == ["customer_id"] + features.FEATURES


def test_purchases_on_or_after_the_date_change_nothing(spark):
    articles = _articles(spark)
    before = features.as_of(spark.createDataFrame(HISTORY, SCHEMA), articles, AS_OF)
    with_later = features.as_of(spark.createDataFrame(HISTORY + LATER, SCHEMA), articles, AS_OF)
    assert _rows(before) == _rows(with_later)


def test_labels_cover_customers_with_history_only(spark):
    tx = spark.createDataFrame(HISTORY + LATER, SCHEMA)
    window = Window("test", history_end=AS_OF, start=AS_OF, end=date(2020, 2, 27))
    feats = features.as_of(tx, _articles(spark), window.history_end)
    got = {r.customer_id: r.bought for r in features.labels(feats, tx, window).collect()}
    assert got == {"c1": 1, "c3": 0}   # c2 bought in the window but had no history to predict from
