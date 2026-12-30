"""Recommendations: MAP@12 against hand-worked numbers, customer groups, and the simple models on tiny histories."""

from datetime import date, timedelta

import pytest

from retailpulse import recommend as rec

START = date(2020, 9, 16)
SCHEMA = "purchase_date date, customer_id string, article_id string, quantity int"


def _tx(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def test_ap_at_12_matches_a_hand_count():
    assert rec.ap_at_k(["a", "x", "b"], {"a", "b"}) == pytest.approx((1 / 1 + 2 / 3) / 2)
    assert rec.ap_at_k(["a", "a", "b"], {"a", "b"}) == pytest.approx((1 / 1 + 2 / 3) / 2)   # a repeat counts once
    assert rec.ap_at_k(["x", "y"], {"a"}) == 0.0 and rec.ap_at_k(["a"], set()) == 0.0
    many = {f"t{i}" for i in range(20)}
    assert rec.ap_at_k([f"t{i}" for i in range(12)], many) == 1.0      # divided by 12, not by 20
    assert rec.ap_at_k(["x"] * 12 + ["a"], {"a"}) == 0.0               # the 13th place is not scored


def test_map_counts_a_missing_customer_as_zero():
    assert rec.map_at_k({"c1": ["a"]}, {"c1": ["a"], "c2": ["b"]}) == 0.5


def test_fill_keeps_order_drops_repeats_and_cuts_to_12():
    assert rec.fill(["a", "b"], ["b", "c", "d"], k=3) == ["a", "b", "c"]
    assert len(rec.fill([], [f"p{i}" for i in range(20)])) == 12


def test_groups_come_from_the_history_alone(spark):
    history = _tx(spark, [(START - timedelta(days=3), "active", "a", 1),
                          (START - timedelta(days=60), "lapsed", "a", 1)])
    got = rec.groups_of(history, ["active", "lapsed", "new"], START)
    assert got == {"active": "active", "lapsed": "lapsed", "new": "new"}


def test_popular_counts_units_in_the_last_week_only(spark):
    d = START - timedelta(days=2)
    history = _tx(spark, [(d, "c1", "a", 3), (d, "c2", "b", 1), (d, "c3", "b", 1), (d, "c4", "c", 2),
                          (START - timedelta(days=30), "c5", "old", 50)])            # outside the week
    assert rec.popular(history, START, n=3) == ["a", "b", "c"]   # b and c tie on 2 units: by article id


def test_repurchase_puts_the_most_recent_first_for_scored_customers(spark):
    history = _tx(spark, [(START - timedelta(days=10), "c1", "old", 5), (START - timedelta(days=2), "c1", "new", 1),
                          (START - timedelta(days=40), "c1", "too_old", 9), (START - timedelta(days=1), "c9", "x", 1)])
    assert rec.repurchase(history, ["c1"], START) == {"c1": ["new", "old"]}   # c9 is not scored


def test_bought_together_uses_shared_baskets_and_skips_owned_articles(spark):
    d = START - timedelta(days=5)
    history = _tx(spark, [
        (d, "u1", "A", 1), (d, "u1", "B", 1),            # A and B share two baskets
        (d, "u2", "A", 1), (d, "u2", "B", 1),
        (d, "u3", "A", 1), (d, "u3", "C", 1),            # A and C only one: below min_pairs
        (START - timedelta(days=2), "me", "A", 1),
        (START - timedelta(days=2), "has_b", "A", 1), (START - timedelta(days=2), "has_b", "B", 1),
    ])
    got = rec.bought_together(history, ["me", "has_b"], START)
    assert got["me"] == ["B"]
    assert "B" not in got.get("has_b", [])               # already owned: left to repurchase


def test_evaluate_fills_every_list_and_splits_by_group():
    truth = {"c1": ["a"], "c2": ["p1"], "c3": ["z"]}
    out = rec.evaluate({"c1": ["a"]}, truth, {"c1": "active", "c2": "new", "c3": "lapsed"}, fallback=["p1", "p2"])
    assert out["customers"] == 3 and out["map12"] == pytest.approx((1 + 1 + 0) / 3, abs=1e-5)
    assert out["by_group"]["new"] == {"customers": 1, "map12": 1.0}      # popularity filled in, and was right
    assert out["by_group"]["lapsed"]["map12"] == 0.0


def _two_tastes(spark):
    """20 customers buy the A articles, 20 the B articles; 'probe' bought A1 and A2."""
    d = START - timedelta(days=10)
    rows = []
    for i in range(20):
        rows += [(d, f"a{i}", f"A{j}", 1) for j in range(1, 6)]
        rows += [(d, f"b{i}", f"B{j}", 1) for j in range(1, 6)]
    rows += [(d, "probe", "A1", 1), (d, "probe", "A2", 1)]
    return _tx(spark, rows)


def test_als_recommends_from_the_customers_own_taste(spark):
    got = rec.als(_two_tastes(spark), ["probe", "unknown"], START, rank=4, iters=15, reg=0.01, alpha=10.0)
    assert set(got["probe"][:5]) == {f"A{j}" for j in range(1, 6)}      # the A side ranks first
    assert "unknown" not in got                                          # no history: popularity fills in


def test_similar_text_finds_articles_described_alike(spark):
    d = START - timedelta(days=3)
    articles = spark.createDataFrame([
        ("bought", "Ribbed vest", "Vest top", "Black", "Solid", "Womens Basic", "Ribbed jersey vest top with narrow straps"),
        ("twin", "Ribbed vest", "Vest top", "White", "Solid", "Womens Basic", "Ribbed jersey vest top with narrow straps"),
        ("other", "Denim jacket", "Jacket", "Blue", "Denim", "Mens Outerwear", "Jacket in washed denim with buttons"),
        ("pad1", "Wool coat", "Coat", "Grey", "Melange", "Womens Outerwear", "Long coat in a wool blend"),
        ("pad2", "Linen shirt", "Shirt", "Beige", "Solid", "Mens Shirts", "Shirt in airy linen with a collar"),
    ], "article_id string, prod_name string, product_type_name string, colour_group_name string, "
       "graphical_appearance_name string, section_name string, detail_desc string")
    history = _tx(spark, [(d, "me", "bought", 1), (d, "x", "twin", 1), (d, "x", "other", 1),
                          (d, "x", "pad1", 1), (d, "x", "pad2", 1)])
    got = rec.similar_text(history, articles, ["me"], START, min_cosine=0.3)
    assert got["me"][0] == "twin" and "bought" not in got["me"]


def test_blend_rewards_agreement_and_weights():
    lists = {"m1": {"c": ["a", "b"]}, "m2": {"c": ["b", "z"]}}
    assert rec.blend(lists, {"m1": 1.0, "m2": 1.0}, ["c"], fallback=["p"], k=3)["c"] == ["b", "a", "z"]   # b on both lists
    assert rec.blend(lists, {"m1": 1.0, "m2": 0.0}, ["c"], fallback=["p"], k=3)["c"] == ["a", "b", "z"]
    assert rec.blend({}, {"m1": 1.0}, ["new"], fallback=["p1", "p2"], k=2) == {"new": ["p1", "p2"]}


def test_tune_blend_drops_a_model_that_only_adds_noise():
    truth = {f"c{i}": [f"z_good{i}"] for i in range(20)}
    lists = {"helpful": {c: [items[0]] for c, items in truth.items()},
             "noise": {c: [f"a_junk{i}" for i in range(12)] for c in truth}}   # wins every tie at equal weights
    weights = rec.tune_blend(lists, truth, fallback=["p"])
    assert weights["noise"] < weights["helpful"]
    assert rec.map_at_k(rec.blend(lists, weights, list(truth), ["p"]), truth) == 1.0
