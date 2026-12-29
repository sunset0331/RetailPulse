"""Basket rules: hand-computed numbers, agreement with Phase 1's MapReduce, and the year-on-year check."""

import random
from datetime import date, timedelta

import pandas as pd
import pytest

from retailpulse import concepts, rules


def _frames(spark, baskets, start=date(2019, 1, 1)):
    """Transactions and articles from baskets given as lists of product types (one basket = one customer-day)."""
    tx = [(f"c{i}", day, f"art_{t}") for i, (day, items) in enumerate(baskets) for t in items]
    types = sorted({t for _, items in baskets for t in items} - {"MISSING"})
    articles = spark.createDataFrame([(f"art_{t}", t) for t in types], "article_id string, product_type_name string")
    return spark.createDataFrame(tx, "customer_id string, purchase_date date, article_id string"), articles


def _rule(table, antecedent, consequent):
    """The one row of a rules table for antecedent -> consequent."""
    hit = table[(table.antecedent == antecedent) & (table.consequent == consequent)]
    assert len(hit) == 1, (antecedent, consequent)
    return hit.iloc[0]


def test_numbers_match_a_hand_count(spark):
    d = date(2019, 1, 1)
    tx = spark.createDataFrame([
        ("c1", d, "a1"), ("c1", d, "a2"), ("c1", d, "a3"),          # bikini top twice (two articles): counted once
        ("c1", d + timedelta(days=1), "a1"),                         # same customer, another day: another basket
        ("c2", d, "a1"), ("c2", d, "a2"), ("c2", d, "a4"),
        ("c3", d, "a4"),
        ("c4", d, "a2"), ("c4", d, "a9"),                            # a9 is not in articles: "Unknown"
    ], "customer_id string, purchase_date date, article_id string")
    articles = spark.createDataFrame([("a1", "Bikini top"), ("a2", "Swimwear bottom"), ("a3", "Bikini top"),
                                      ("a4", "Dress")], "article_id string, product_type_name string")
    b = rules.baskets(tx, articles)
    assert sorted(tuple(r.items) for r in b.collect()) == sorted([
        ("Bikini top", "Swimwear bottom"), ("Bikini top",), ("Bikini top", "Dress", "Swimwear bottom"),
        ("Dress",), ("Swimwear bottom", "Unknown")])
    p = rules.profile(b)
    assert (p["baskets"], p["distinct_items"], p["mean_items_per_basket"], p["share_single_item"]) == (5, 4, 1.8, 0.4)
    assert p["baskets_by_size"] == {"1": 2, "2": 2, "3": 1}

    sets, found, n = rules.mine(b, min_support=0.4, min_confidence=0.05)
    assert n == 5
    assert dict(zip(sets["items"], sets["freq"])) == {("Bikini top",): 3, ("Swimwear bottom",): 3, ("Dress",): 2,
                                                      ("Bikini top", "Swimwear bottom"): 2}
    r = _rule(found, ("Bikini top",), "Swimwear bottom")
    assert r["baskets"] == 2 and r["support"] == pytest.approx(0.4)
    assert r["confidence"] == pytest.approx(2 / 3) and r["lift"] == pytest.approx((2 / 3) / (3 / 5))
    gain = rules.improvement(found, sets, n).loc[r.name]
    assert gain["best_shorter_rule"] == "(any basket) -> Swimwear bottom"
    assert gain["improvement"] == pytest.approx(2 / 3 - 3 / 5)   # confidence minus the bottom's own support


def test_counts_agree_with_phase1_mapreduce_and_rules_with_item_sets(spark):
    rng = random.Random(7)
    types = ["Bikini top", "Swimwear bottom", "Dress", "Trousers", "Sweater", "Socks"]
    baskets = []
    for _ in range(300):
        items = rng.sample(types, rng.choice([1, 1, 2, 2, 3, 4]))
        if "Bikini top" in items and rng.random() < 0.7:
            items.append("Swimwear bottom")
        baskets.append((date(2019, 1, 1), sorted(set(items))))
    tx, articles = _frames(spark, baskets)
    sets, found, n = rules.mine(rules.baskets(tx, articles), min_support=0.001, min_confidence=0.0)
    mapreduce = concepts.mapreduce_cooccurrence(spark, tx, articles, top=100)
    assert mapreduce["baskets"] == n == 300
    freq = dict(zip(sets["items"], sets["freq"]))
    assert len(mapreduce["top_pairs"]) == mapreduce["distinct_pairs"] == sum(sets["size"] == 2)
    for p in mapreduce["top_pairs"]:
        assert freq[tuple(sorted((p["type_a"], p["type_b"])))] == p["baskets"]

    again = rules.measure(found, sets, n)   # the same numbers from item-set counts alone
    for col in ("support", "confidence", "lift"):
        assert (again[col] - found[col]).abs().max() < 1e-12


def test_improvement_is_the_gain_over_the_best_shorter_rule():
    # baskets: {a,b,c} x2, {a,c}, {b}, {a}; every subset's count, as FP-Growth would give them
    sets = pd.DataFrame({"items": [("a",), ("b",), ("c",), ("a", "b"), ("a", "c"), ("b", "c"), ("a", "b", "c")],
                         "freq": [4, 3, 3, 2, 3, 2, 2]})
    found = pd.DataFrame({"antecedent": [("a", "b"), ("a",), ("c",)], "consequent": ["c", "c", "a"]})
    out = rules.improvement(found, sets, n=5)
    # a + b -> c is certain (2/2); its shorter rules: a -> c 3/4, b -> c 2/3, any basket -> c 3/5
    assert out.loc[0, "best_shorter_rule"] == "a -> c" and out.loc[0, "improvement"] == pytest.approx(1 - 3 / 4)
    assert out.loc[1, "best_shorter_rule"] == "(any basket) -> c" and out.loc[1, "improvement"] == pytest.approx(3 / 4 - 3 / 5)
    assert out.loc[2, "best_shorter_confidence"] == pytest.approx(4 / 5) and out.loc[2, "improvement"] == pytest.approx(1 / 5)


def test_cross_check_reads_phase1_results(spark, tmp_path):
    sets = pd.DataFrame({"items": [("A",), ("B",), ("A", "B"), ("A", "C")], "freq": [9, 8, 5, 3]})
    pd.DataFrame({"type_a": ["A", "C"], "type_b": ["B", "A"], "baskets": [5, 4]}).to_csv(
        tmp_path / "cooccurrence_top_pairs.csv", index=False)
    (tmp_path / "concepts.json").write_text('{"mapreduce_cooccurrence": {"baskets": 20}}')
    out = rules.cross_check(sets, 20, tmp_path)
    assert (out["pairs_compared"], out["pairs_equal"], out["baskets_equal"]) == (2, 1, True)
    assert [p["equal"] for p in out["pairs"]] == [True, False]   # C + A is 3 here, 4 in "Phase 1"
    assert rules.cross_check(sets, 20, tmp_path / "missing") is None


def test_rules_from_year_one_are_measured_on_year_two(spark):
    y1, y2 = date(2019, 1, 1), date(2020, 1, 2)   # the cut is 365 days after the first day
    year1 = [["a", "b"]] * 4 + [["c", "d"]] * 2 + [["a"]] * 2 + [["e", "f"]] * 2 + [["g", "h"]] * 2
    year2 = [["a", "b"]] * 3 + [["c"]] * 3 + [["d"]] + [["e", "f"]] * 2 + [["g", "h"]] * 2 + [["e"]]
    tx, articles = _frames(spark, [(y1, b) for b in year1] + [(y2, b) for b in year2])
    summary, table = rules.stability(tx, articles, min_support=0.15, min_confidence=0.05)
    # each pair once, as its more confident rule: b -> a (b always comes with a), c-d, e-f, g-h
    assert (summary["year1_baskets"], summary["year2_baskets"], summary["rules_year1"]) == (12, 12, 4)
    assert summary["still_frequent_in_year2"] == 3 and summary["share_lift_same_side_of_1"] == 1.0
    # lifts: year one a-b 2, e-f 6, g-h 6 (exact ties); year two 4, 4, 6. Ranks (1, 2.5, 2.5) and (1.5, 1.5, 3)
    assert summary["lift_rank_correlation"] == pytest.approx(0.5)
    ba = _rule(table, ("b",), "a")
    assert ba["lift_year1"] == pytest.approx(2.0) and ba["lift_year2"] == pytest.approx(4.0)
    assert table["lift_year2"].isna().sum() == 1   # c and d never share a basket in year two
    # year-one support: b -> a 4/12, the three others 2/12; bands start at the 0.15 floor
    assert summary["still_frequent_by_year1_support"]["15-22.5 %"] == {"rules": 3, "share_still_frequent": 0.6667}
    assert summary["still_frequent_by_year1_support"]["30-75 %"] == {"rules": 1, "share_still_frequent": 1.0}
    assert summary["crossed_1"] == 0 and summary["crossed_1_max_distance_from_1_in_year1"] is None


def test_rank_correlation_is_spearman():
    x, y = pd.Series([1.0, 2.0, 3.0, 4.0]), pd.Series([10.0, 30.0, 20.0, 40.0])
    assert rules.rank_correlation(x, y) == pytest.approx(1 - 6 * 2 / (4 * (16 - 1)))   # 1 - 6 sum(d^2) / n(n^2 - 1)
    assert rules.rank_correlation(x, -y) == pytest.approx(-0.8)
    tied = pd.Series([0.1 + 0.2, 0.3, 1.0])   # 0.30000000000000004 and 0.3: one value, so one shared rank
    assert rules.rank_correlation(tied, pd.Series([2.0, 1.0, 3.0])) == pytest.approx(0.8660254, abs=1e-6)


def test_distinct_sets_keeps_one_direction_per_pair():
    found = pd.DataFrame({"antecedent": [("a",), ("b",), ("a", "b")], "consequent": ["b", "a", "c"],
                          "confidence": [0.4, 0.9, 0.5], "lift": [2.0, 2.0, 3.0]})
    out = rules.distinct_sets(found)
    assert list(zip(out.antecedent, out.consequent)) == [(("a", "b"), "c"), (("b",), "a")]
    assert rules.flat(out)["rule"].tolist() == ["a + b -> c", "b -> a"]
    triples = pd.DataFrame({"antecedent": [("a", "b"), ("a", "c"), ("a",), ("b",)], "consequent": ["c", "b", "b", "a"],
                            "confidence": [0.5, 0.3, 0.4, 0.9], "lift": [3.0, 2.5, 2.0, 2.0]})
    kept = rules.distinct_sets(triples, pairs_only=True)
    assert rules.flat(kept)["rule"].tolist() == ["a + b -> c", "a + c -> b", "b -> a"]   # the pair merges, the set does not
    by_gain = rules.distinct_sets(triples.assign(improvement=[0.1, 0.3, 0.0, 0.0]), by="improvement")
    # {a,b,c} keeps its larger gain; the pair's two rules tie at 0, so the text decides (a -> b)
    assert rules.flat(by_gain)["rule"].tolist() == ["a + c -> b", "a -> b"]
