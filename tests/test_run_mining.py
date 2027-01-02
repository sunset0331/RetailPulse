"""End to end on a fixture lake: bronze, silver, then scripts/run_mining.py and the files it writes."""

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

from retailpulse import bronze, silver
from fixtures import write_raw

ROOT = Path(__file__).resolve().parents[1]
VEST, BRA = "0108775015", "0110065001"   # the fixture articles: product types Vest top and Bra


def _transactions(raw: Path) -> None:
    """30 baskets over two years: 15 hold both types, 10 Bra only, 5 Vest top only."""
    lines = ["t_dat,customer_id,article_id,price,sales_channel_id"]
    for i in range(30):
        day = "2018-09-20" if i % 2 == 0 else "2019-10-01"   # the year-on-year cut is 2019-09-20
        customer = f"{i:064d}"
        if i < 20:
            lines.append(f"{day},{customer},{VEST},0.0508474576271186,2")
        if i < 15 or i >= 20:
            lines.append(f"{day},{customer},{BRA},0.0304915254237288,1")
    (raw / "transactions_train.csv").write_text("\n".join(lines) + "\n")


def test_run_mining_writes_the_rules_and_passes_the_cross_check(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    _transactions(raw)
    for name in ("articles", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.articles(read("articles")).write.format("delta").save(str(lake / "silver/articles"))
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month") \
        .save(str(lake / "silver/transactions"))
    phase1 = tmp_path / "phase1"
    phase1.mkdir()
    pd.DataFrame({"type_a": ["Bra"], "type_b": ["Vest top"], "baskets": [15]}).to_csv(
        phase1 / "cooccurrence_top_pairs.csv", index=False)
    (phase1 / "concepts.json").write_text(json.dumps({"mapreduce_cooccurrence": {"baskets": 30}}))

    out = tmp_path / "out"
    done = subprocess.run([sys.executable, str(ROOT / "scripts/run_mining.py"), "--lake", str(lake), "--out", str(out),
                           "--memory", "1g", "--phase1", str(phase1), "--steps", "rules"], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]

    run = json.loads((out / "mining.json").read_text())
    assert run["steps"] == ["rules"] and run["last_day"] == "2019-10-01"
    assert run["windows"]["recommender_final"]["start"] == "2019-09-25"
    summary = json.loads((out / "rules" / "rules.json").read_text())
    assert summary["baskets"]["baskets"] == 30 and summary["itemsets_by_size"] == {"1": 2, "2": 1}
    assert summary["rules"] == 2 and len(summary["top_pairs_by_lift"]) == 1   # Bra -> Vest top and back: one pair
    assert summary["top_longer_by_improvement"] == [] and summary["rules_with_min_improvement_by_size"] == {}
    assert summary["cross_check"]["pairs_equal"] == 1 and summary["cross_check"]["baskets_equal"]
    assert summary["stability"]["rules_year1"] == 1 and summary["stability"]["still_frequent_in_year2"] == 1   # one pair, once
    for name in ("rules.csv", "itemsets.csv", "stability.csv", "cross_check.csv"):
        assert (out / "rules" / name).stat().st_size > 0, name
    assert sorted(pd.read_csv(out / "rules" / "rules.csv")["rule"]) == ["Bra -> Vest top", "Vest top -> Bra"]


def _regulars(raw: Path) -> None:
    """200 customers buying every 5 days from 1 Jan 2020; the odd ones stop on 15 Mar."""
    from datetime import date, timedelta

    lines = ["t_dat,customer_id,article_id,price,sales_channel_id"]
    for i in range(200):
        stop = date(2020, 6, 30) if i % 2 == 0 else date(2020, 3, 15)
        day = date(2020, 1, 1) + timedelta(days=i % 5)
        while day <= stop:
            lines.append(f"{day},{i:064d},{VEST if i % 3 else BRA},0.0508474576271186,{2 if i % 4 else 1}")
            day += timedelta(days=5)
    (raw / "transactions_train.csv").write_text("\n".join(lines) + "\n")


def test_run_mining_segments_and_repeat_steps(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    _regulars(raw)
    for name in ("articles", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.articles(read("articles")).write.format("delta").save(str(lake / "silver/articles"))
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month") \
        .save(str(lake / "silver/transactions"))

    out = tmp_path / "out"
    done = subprocess.run([sys.executable, str(ROOT / "scripts/run_mining.py"), "--lake", str(lake), "--out", str(out),
                           "--memory", "1g", "--steps", "segments,repeat", "--warehouse", str(tmp_path / "none")],
                          capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    assert json.loads((out / "mining.json").read_text())["steps"] == ["segments", "repeat"]

    seg = json.loads((out / "segments" / "segments.json").read_text())
    assert seg["customers"] == 200 and sum(seg["rfm_counts"].values()) == 200 and seg["rfm_check"] is None
    assert 3 <= seg["k"] <= 8 and sorted(seg["silhouette"]) == [str(k) for k in range(3, 9)]
    assert len(seg["profile"]) == seg["k"] and -1 <= seg["adjusted_rand_vs_rfm"] <= 1
    assert len(pd.read_csv(out / "segments" / "profile.csv")) == seg["k"]

    rep = json.loads((out / "repeat" / "repeat.json").read_text())
    assert rep["customers"] == {"train": 200, "test": 200} and rep["base_rate"]["train"] == 0.5
    assert all(rep["metrics"][m]["roc_auc"] > 0.95 for m in ("recency_rule", "logistic", "gbt"))
    assert "brier" in rep["metrics"]["gbt"] and "brier" not in rep["metrics"]["recency_rule"]
    assert len(pd.read_csv(out / "repeat" / "deciles.csv")) == 30
    assert len(pd.read_csv(out / "repeat" / "importances.csv")) == 17


def test_run_mining_recommend_step(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    _regulars(raw)
    for name in ("articles", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.articles(read("articles")).write.format("delta").save(str(lake / "silver/articles"))
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month") \
        .save(str(lake / "silver/transactions"))

    out = tmp_path / "out"
    done = subprocess.run([sys.executable, str(ROOT / "scripts/run_mining.py"), "--lake", str(lake), "--out", str(out),
                           "--memory", "1g", "--steps", "recommend"], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    summary = json.loads((out / "recommend" / "recommend.json").read_text())
    assert summary["windows"]["final"]["start"] == "2020-06-24" and summary["windows"]["tune"]["end"] == "2020-06-23"
    for name in ("tune", "final"):
        r = summary["results"][name]
        assert r["customers"] == 100 and r["group_sizes"]["active"] == 100        # the even half, all active
        assert set(r["models"]) == {"popularity", "repurchase", "bought_together", "als", "similar_text", "blend"}
        assert all(0 <= m["map12"] <= 1 for m in r["models"].values())
        assert r["models"]["repurchase"]["coverage"] == 1.0                       # every buyer bought before
    assert set(summary["results"]["final"]["blend_weights"]) <= {"repurchase", "bought_together", "als", "similar_text"}
    table = pd.read_csv(out / "recommend" / "map12.csv")
    assert len(table) == 2 * 6 * 4                                                # windows x models x (all + 3 groups)


def test_run_mining_forecast_step(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    _regulars(raw)
    for name in ("articles", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.articles(read("articles")).write.format("delta").save(str(lake / "silver/articles"))
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month") \
        .save(str(lake / "silver/transactions"))

    out = tmp_path / "out"
    done = subprocess.run([sys.executable, str(ROOT / "scripts/run_mining.py"), "--lake", str(lake), "--out", str(out),
                           "--memory", "1g", "--steps", "forecast"], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    summary = json.loads((out / "forecast" / "forecast.json").read_text())
    assert summary["departments"]["kept"] == 2 and summary["departments"]["share_of_units"] == 1.0
    assert summary["weeks"]["first"] == "2020-01-01"                # a Wednesday: the first week is complete and kept
    assert {r["model"] for r in summary["scores"]} == {"naive", "seasonal_naive", "gradient_boosting"}
    for name in ("weekly_departments.csv", "backtest.csv", "scores.csv"):
        assert (out / "forecast" / name).stat().st_size > 0, name
    assert len(pd.read_csv(out / "forecast" / "scores.csv")) == 3 * 4
