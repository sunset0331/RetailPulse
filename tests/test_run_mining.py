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
                           "--memory", "1g", "--phase1", str(phase1)], capture_output=True, text=True)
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
