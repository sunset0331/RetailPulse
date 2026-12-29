"""Repeat purchase: hand-worked metrics, the recency rule, and both models end to end on synthetic customers."""

from datetime import date, timedelta

import pytest

from retailpulse import features, repeat, split

SCORED = "customer_id string, bought int, score double"


def test_metrics_match_a_hand_count(spark):
    rows = [(f"c{i}", int(i < 2), 0.9 - 0.1 * i) for i in range(10)]   # the two buyers ranked first
    metrics, table = repeat.evaluate(spark.createDataFrame(rows, SCORED))
    assert metrics["roc_auc"] == 1.0 and metrics["pr_auc"] == 1.0 and metrics["base_rate"] == 0.2
    assert metrics["top_decile_lift"] == 5.0                       # decile 1 holds one buyer: 1.0 / 0.2
    assert metrics["brier"] == pytest.approx(1.45 / 10, abs=1e-4)  # squared gaps .01+.04+.49+.36+.25+.16+.09+.04+.01+0
    assert metrics["ece"] == pytest.approx(3.1 / 10, abs=1e-4)     # one customer per decile: the mean absolute gap
    assert table.customers.tolist() == [1] * 10 and table.buyers.tolist() == [1, 1] + [0] * 8


def test_the_recency_rule_ranks_without_probabilities(spark):
    df = spark.createDataFrame([("a", 3, 1), ("b", 40, 0), ("c", 3, 1), ("d", 90, 0)],
                               "customer_id string, recency_days int, bought int")
    metrics, table = repeat.evaluate(repeat.recency_rule(df), probabilities=False)
    assert metrics["roc_auc"] == 1.0 and "brier" not in metrics and "ece" not in metrics
    assert table.mean_score.isna().all()


def _customers(spark):
    """200 customers buying every 5 days from 1 Jan 2020; the odd ones stop on 15 Mar."""
    rows = []
    for i in range(200):
        stop = date(2020, 6, 30) if i % 2 == 0 else date(2020, 3, 15)
        day = date(2020, 1, 1) + timedelta(days=i % 5)
        while day <= stop:
            rows.append((day, f"c{i:03d}", "ladies" if i % 3 else "mens", 2 if i % 4 else 1, 1, 0.03))
            day += timedelta(days=5)
    tx = spark.createDataFrame(rows, "purchase_date date, customer_id string, article_id string, "
                                     "sales_channel_id int, quantity int, revenue double")
    articles = spark.createDataFrame([("ladies", "Ladieswear"), ("mens", "Menswear")],
                                     "article_id string, index_group_name string")
    return tx, articles


def test_both_models_learn_who_keeps_buying(spark):
    tx, articles = _customers(spark)
    windows = split.classifier_windows(split.last_day(tx))
    train, test = repeat.dataset(tx, articles, windows["train"]), repeat.dataset(tx, articles, windows["test"])
    assert train.count() == 200 and train.agg({"bought": "sum"}).first()[0] == 100   # the even half buys in May-June

    logistic, gbt = repeat.fit_logistic(train), repeat.fit_gbt(train)
    for model, logs in ((logistic, True), (gbt, False)):
        metrics, table = repeat.evaluate(repeat.scored(model, test, logs=logs))
        assert metrics["roc_auc"] > 0.95 and 0 <= metrics["brier"] < 0.1 and len(table) == 10

    imp = repeat.importances(gbt, logistic)
    assert set(imp.feature) == set(features.FEATURES) and imp.gbt_importance.sum() == pytest.approx(1, abs=1e-3)
