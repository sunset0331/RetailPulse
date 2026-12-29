"""Segments: dbt's RFM rules with ties, the check against dbt's counts, K-means on known groups, adjusted Rand."""

import random

import pandas as pd
import pytest

from retailpulse import segments

FEATS = "customer_id string, recency_days int, frequency int, monetary double"


def test_rfm_scores_and_segments_follow_the_dbt_rules(spark):
    # percent rank with n = 6: ranks 1..6 -> 0, .2, .4, .6, .8, 1 -> quintiles 1, 2, 3, 4, 5, 5; ties share the lower rank
    rows = [("A", 1, 10, 6.0), ("B", 1, 1, 5.0), ("C", 3, 8, 4.0), ("D", 4, 9, 3.0), ("E", 5, 1, 2.0), ("F", 6, 3, 1.0)]
    got = {r.customer_id: (r.r_score, r.f_score, r.m_score, r.segment)
           for r in segments.rfm(spark.createDataFrame(rows, FEATS)).collect()}
    assert got == {
        "A": (5, 5, 5, "Champions"),
        "B": (5, 1, 5, "New or promising"),   # tied for the most recent: both score 5
        "C": (3, 4, 4, "Loyal"),
        "D": (2, 5, 3, "At risk"),
        "E": (1, 1, 2, "Hibernating"),        # tied for the fewest days with B: both score 1
        "F": (1, 3, 1, "At risk"),
    }


def test_rfm_check_compares_with_dbt_counts(tmp_path):
    csv = tmp_path / "business_rfm_segments.csv"
    pd.DataFrame({"segment": ["Champions", "Hibernating"], "customers": [3, 2]}).to_csv(csv, index=False)
    same = segments.rfm_check({"Champions": 3, "Hibernating": 2}, csv)
    assert same["all_equal"] and len(same["segments"]) == 6
    assert not segments.rfm_check({"Champions": 3, "Hibernating": 1}, csv)["all_equal"]
    assert segments.rfm_check({}, tmp_path / "missing.csv") is None


def test_kmeans_finds_three_separated_groups(spark):
    rnd = random.Random(0)
    centres = {"a": (0.0, 0.0), "b": (10.0, 0.0), "c": (0.0, 10.0)}
    rows = [(f"{g}{i}", cx + rnd.gauss(0, 0.5), cy + rnd.gauss(0, 0.5)) for g, (cx, cy) in centres.items() for i in range(30)]
    df = spark.createDataFrame(rows, "customer_id string, x1 double, x2 double")
    k, silhouettes, assigned = segments.kmeans(df, k_range=range(2, 6), columns=["x1", "x2"])
    assert k == 3 and silhouettes[3] == max(silhouettes.values()) and silhouettes[3] > 0.8
    clusters = {}
    for r in assigned.collect():
        clusters.setdefault(r.customer_id[0], set()).add(r.cluster)
    assert all(len(c) == 1 for c in clusters.values()) and len(set.union(*clusters.values())) == 3


def test_clusters_are_numbered_by_revenue_and_profiled(spark):
    feats = segments.rfm(spark.createDataFrame(
        [("A", 1, 10, 6.0), ("B", 1, 1, 5.0), ("C", 3, 8, 4.0), ("D", 4, 9, 3.0), ("E", 5, 1, 2.0), ("F", 6, 3, 1.0)], FEATS))
    feats_full = feats.select("customer_id", "recency_days", "frequency", "monetary",
                              *[pytest.importorskip("pyspark.sql.functions").lit(0.5).alias(c) for c in segments.SHARES])
    assigned = spark.createDataFrame([("A", 7), ("B", 7), ("C", 2), ("D", 2), ("E", 2), ("F", 2)],
                                     "customer_id string, cluster int")
    numbered = segments.numbered(assigned, feats_full)
    assert {r.customer_id: r.segment for r in numbered.collect()} == {"A": 1, "B": 1, "C": 2, "D": 2, "E": 2, "F": 2}

    prof = segments.profile(numbered, feats_full).set_index("segment")
    assert prof.loc[1, "customers"] == 2 and prof.loc[1, "share_of_revenue"] == pytest.approx(11 / 21, abs=1e-4)
    assert prof.loc[2, "share_of_customers"] == pytest.approx(4 / 6, abs=1e-4)

    table = segments.crosstab(numbered, feats)
    assert table.loc[1, "Champions"] == 1 and table.loc[1, "New or promising"] == 1 and table.loc[2, "At risk"] == 2
    assert int(table.to_numpy().sum()) == 6


def test_adjusted_rand_index():
    same = pd.DataFrame([[5, 0], [0, 3]])
    assert segments.adjusted_rand(same) == 1.0
    assert segments.adjusted_rand(pd.DataFrame([[0, 5], [3, 0]])) == 1.0             # renamed clusters: same grouping
    assert segments.adjusted_rand(pd.DataFrame([[2, 0, 0], [0, 1, 1]])) == pytest.approx(4 / 7)   # [0,0,1,1] vs [0,0,1,2]
