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
