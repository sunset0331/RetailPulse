"""Every README chart draws from small tables shaped like the warehouse results (no Spark needed)."""

import json

import pandas as pd
import pytest

from retailpulse import charts


@pytest.fixture
def tables(tmp_path):
    d = tmp_path / "olap"
    d.mkdir()
    weeks = pd.date_range("2020-03-04", periods=10, freq="7D")
    pd.DataFrame({"retail_week_start": weeks, "days_in_data": 7, "full_week": True, "units": 100,
                  "revenue": range(100, 110), "buyers": 50,
                  "channel_2_share": [0.7, 0.75, 1.0, 1.0, 1.0, 0.8, 0.7, 0.72, 0.74, 0.71]}).to_csv(d / "business_weekly_sales.csv", index=False)
    pd.DataFrame({"level": ["all", "index group", "index group", "section", "section"],
                  "index_group_name": [None, "Ladieswear", "Divided", "Ladieswear", "Divided"],
                  "section_name": [None, None, None, "Womens Everyday", "Divided Collection"],
                  "department_no": None, "department_name": None, "units": 1,
                  "revenue": [10, 7, 3, 7, 3], "share_of_level": [1, 0.7, 0.3, 0.7, 0.3]}).to_csv(d / "olap_rollup_product_hierarchy.csv", index=False)
    pd.DataFrame({"channel": ["Channel 1", "Channel 2"] * 2, "age_band": ["16-24", "16-24", "25-34", "25-34"],
                  "grouping_id": 0, "customers": 10, "units": 10, "revenue": 1,
                  "revenue_per_customer": [0.2, 0.4, 0.3, 0.8]}).to_csv(d / "olap_cube_channel_age.csv", index=False)
    pd.DataFrame({"cohort": ["2019-01", "2019-01", "2019-02"], "customers": 10, "months_since_first": [1, 2, 1],
                  "active": [3, 2, 4], "retention": [0.3, 0.2, 0.4]}).to_csv(d / "business_cohort_retention.csv", index=False)
    pd.DataFrame({"segment": ["Champions", "Hibernating"], "customers": [3, 3], "share_of_customers": [0.5, 0.5],
                  "share_of_revenue": [0.9, 0.1], "median_recency_days": [20, 500],
                  "median_purchase_days": [10, 1]}).to_csv(d / "business_rfm_segments.csv", index=False)
    pd.DataFrame({"index_group_name": ["Sport", "Divided"], "revenue_oct18_sep19": [10, 10],
                  "revenue_oct19_sep20": [11, 8], "growth": [0.1, -0.2]}).to_csv(d / "business_yoy_index_group.csv", index=False)
    concepts = tmp_path / "concepts"
    concepts.mkdir()
    pd.DataFrame({"type_a": ["Bikini top", "Dress"], "type_b": ["Swimwear bottom", "Trousers"], "baskets": [5, 4],
                  "support": [0.05, 0.04], "confidence_a_to_b": [0.8, 0.2], "lift": [12.1, 0.87]}).to_csv(
        concepts / "cooccurrence_top_pairs.csv", index=False)
    (concepts / "concepts.json").write_text(json.dumps({
        "partition_pruning": {"files_read_without": 400, "files_read_with_partition_filter": 16,
                              "seconds_without": 10.0, "seconds_with_partition_filter": 1.7},
        "broadcast_join": {"seconds_shuffle_join": 38.4, "seconds_broadcast_join": 9.9},
        "caching": {"seconds_two_queries_uncached": 50.1, "seconds_two_queries_cached": 0.7},
        "skew_and_salting": {"without_salt": {"max_over_median": 1.19}, "with_salt": {"max_over_median": 1.04}},
        "delta_optimize_zorder": {"files_before": 400, "files_after": 25}}))
    charts.CONCEPTS_DIR = concepts
    rules = tmp_path / "mining" / "rules"
    rules.mkdir(parents=True)
    (rules / "rules.json").write_text(json.dumps({
        "baskets": {"baskets": 9080179}, "highlight_min_support": 0.002,
        "top_longer_by_improvement": [
            {"rule": "Blazer + Shirt -> Trousers", "confidence": 0.54, "best_shorter_rule": "Blazer -> Trousers",
             "best_shorter_confidence": 0.37, "improvement": 0.17},
            {"rule": "Boots + Trousers -> Sweater", "confidence": 0.44, "best_shorter_rule": "Boots -> Sweater",
             "best_shorter_confidence": 0.26, "improvement": 0.18}],
        "stability": {"rules_year1": 5, "still_frequent_in_year2": 4, "lift_rank_correlation": 0.9}}))
    pd.DataFrame({"rule": list("abcde"), "lift_year1": [12.1, 6.2, 1.3, 0.8, 1.1],
                  "lift_year2": [11.0, 5.0, 1.2, 0.9, None]}).to_csv(rules / "stability.csv", index=False)
    seg = tmp_path / "mining" / "segments"
    seg.mkdir()
    (seg / "segments.json").write_text(json.dumps({
        "customers": 1000, "as_of": "2020-09-23", "k": 3, "silhouette": {"3": 0.31, "4": 0.28},
        "adjusted_rand_vs_rfm": 0.42, "rfm_check": {"all_equal": True},
        "profile": [{"segment": i, "share_of_customers": c, "share_of_revenue": r, "median_recency_days": rec,
                     "median_frequency": f} for i, c, r, rec, f in ((1, 0.3, 0.7, 20, 12), (2, 0.3, 0.2, 90, 3),
                                                                    (3, 0.4, 0.1, 400, 1))]}))
    pd.DataFrame({"segment": [1, 2, 3], "Champions": [250, 20, 0], "Loyal": [50, 150, 10],
                  "Hibernating": [0, 130, 390]}).to_csv(seg / "kmeans_vs_rfm.csv", index=False)
    rep = tmp_path / "mining" / "repeat"
    rep.mkdir()
    (rep / "repeat.json").write_text(json.dumps({
        "windows": {"train": {"history_end": "2020-07-29", "end": "2020-08-25"},
                    "test": {"history_end": "2020-08-26", "end": "2020-09-22"}},
        "customers": {"train": 1000, "test": 1000}, "base_rate": {"train": 0.15, "test": 0.16},
        "metrics": {"recency_rule": {"roc_auc": 0.74, "pr_auc": 0.35},
                    "logistic": {"roc_auc": 0.78, "pr_auc": 0.40, "brier": 0.11, "ece": 0.01},
                    "gbt": {"roc_auc": 0.80, "pr_auc": 0.43, "brier": 0.10, "ece": 0.005}}}))
    rows = []
    for model, top in (("recency_rule", 0.5), ("logistic", 0.6), ("gbt", 0.65)):
        for dcl in range(1, 11):
            rate = top * (11 - dcl) / 10
            rows.append((model, dcl, 100, round(100 * rate), rate, None if model == "recency_rule" else rate * 0.95))
    pd.DataFrame(rows, columns=["model", "decile", "customers", "buyers", "buy_rate", "mean_score"]).to_csv(
        rep / "deciles.csv", index=False)
    recd = tmp_path / "mining" / "recommend"
    recd.mkdir()
    (recd / "recommend.json").write_text(json.dumps({
        "windows": {"tune": {"start": "2020-09-09", "end": "2020-09-15"},
                    "final": {"start": "2020-09-16", "end": "2020-09-22"}},
        "results": {"final": {"customers": 1000, "group_sizes": {"active": 600, "lapsed": 300, "new": 100},
                              "blend_weights": {"repurchase": 2.0, "als": 1.0}}}}))
    rows = []
    for window, shift in (("tune", 0.001), ("final", 0.0)):
        for model, base in (("popularity", 0.008), ("repurchase", 0.02), ("bought_together", 0.012), ("als", 0.015),
                            ("similar_text", 0.011), ("blend", 0.025)):
            rows.append((window, model, "all", 1000, base + shift))
            rows += [(window, model, g, n, base * f) for g, n, f in (("active", 600, 1.3), ("lapsed", 300, 0.6), ("new", 100, 0.3))]
    pd.DataFrame(rows, columns=["window", "model", "group", "customers", "map12"]).to_csv(recd / "map12.csv", index=False)
    fcd = tmp_path / "mining" / "forecast"
    fcd.mkdir()
    (fcd / "forecast.json").write_text(json.dumps({
        "departments": {"kept": 2, "share_of_units": 0.95}, "weeks": {"first": "2018-09-26", "last": "2020-09-16"},
        "min_coverage": 0.9, "unusual": {"z_flag": 3.5}}))
    wk = pd.date_range("2019-01-02", periods=20, freq="7D")
    pd.DataFrame({"department_no": [1] * 20 + [2] * 20, "department_name": ["a"] * 20 + ["b"] * 20,
                  "week": list(wk) * 2, "units": list(range(100, 120)) * 2}).to_csv(fcd / "weekly_departments.csv", index=False)
    pd.DataFrame([(m, h, w, 1.0, 10) for m, base in (("naive", 0.3), ("seasonal_naive", 0.35), ("gradient_boosting", 0.25))
                  for h, w in ((1, base), (2, base + 0.02), (3, base + 0.03), (4, base + 0.04))],
                 columns=["model", "horizon", "wape", "mase", "forecasts"]).to_csv(fcd / "scores.csv", index=False)
    pd.DataFrame({"week": [wk[5], wk[12]], "departments_flagged": [2, 2], "share": [1.0, 1.0], "up": [2, 0],
                  "down": [0, 2], "total_units": [210, 230], "label": ["Black Friday", "unexplained"]}).to_csv(
        fcd / "unusual_weeks.csv", index=False)
    charts.MINING_DIR = tmp_path / "mining"
    return d


def test_every_chart_draws(tables, tmp_path):
    written = charts.draw_all(tables, tmp_path / "charts")
    assert set(written) == set(charts.CHARTS) and len(written) == 13
    for name, path in written.items():
        assert path is not None and path.stat().st_size > 10_000, name


def test_charts_without_enough_data_are_skipped(tables, tmp_path):
    pd.DataFrame(columns=["index_group_name", "revenue_oct18_sep19", "revenue_oct19_sep20", "growth"]).to_csv(
        tables / "business_yoy_index_group.csv", index=False)
    charts.CONCEPTS_DIR = charts.MINING_DIR = tmp_path / "nowhere"
    names = ["yoy_growth", "bought_together", "spark_concepts", "basket_rules", "customer_segments", "repeat_purchase",
             "recommender_results", "weekly_forecast"]
    assert charts.draw_all(tables, tmp_path / "charts", names) == {n: None for n in names}
