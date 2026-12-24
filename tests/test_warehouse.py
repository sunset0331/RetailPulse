"""End to end on the fixtures: bronze, silver, then the dbt warehouse with all its tests."""

import json
import subprocess
import sys
from pathlib import Path

from retailpulse import bronze, silver
from fixtures import PLACEHOLDER, write_raw

ROOT = Path(__file__).resolve().parents[1]


def test_star_schema_builds_and_passes_its_tests(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    for name in ("articles", "customers", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.customers(read("customers"), [PLACEHOLDER]).write.format("delta").save(str(lake / "silver/customers"))
    silver.articles(read("articles")).write.format("delta").save(str(lake / "silver/articles"))
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month") \
        .save(str(lake / "silver/transactions"))

    out = tmp_path / "out"
    done = subprocess.run([sys.executable, str(ROOT / "scripts/run_warehouse.py"), "--lake", str(lake),
                           "--duckdb", str(tmp_path / "wh.duckdb"), "--out", str(out)], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    summary = json.loads((out / "warehouse_summary.json").read_text())
    assert summary["dbt"]["failed"] == 0 and summary["dbt"]["passed"] >= 30
    assert summary["rows"]["fact_sales"] == 3 and summary["fact_totals"]["units"] == 4
    assert summary["rows"]["dim_customer"] == 4  # three customers and the unknown member
    olap = sorted(p.name for p in (out / "olap").glob("*.csv"))
    assert olap == ["olap_cube_channel_age.csv", "olap_grouping_sets_time.csv",
                    "olap_rollup_product_hierarchy.csv", "olap_slice_dice_pivot.csv"]
