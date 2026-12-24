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
    analyses = sorted(p.stem for p in (ROOT / "warehouse/analyses").glob("*.sql"))
    olap = sorted(p.stem for p in (out / "olap").glob("*.csv"))
    tableau = sorted(p.stem for p in (out / "tableau").glob("*.csv"))
    assert olap == [a for a in analyses if not a.startswith("tableau_")] and len(olap) == 9
    assert tableau == ["tableau_rfm_by_age", "tableau_sales_monthly", "tableau_top_articles"]


def test_snapshot_keeps_the_history_of_a_changed_customer(spark, tmp_path):
    import duckdb
    from pyspark.sql import functions as F

    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    bronze.load(spark, str(raw), str(lake / "bronze"), "customers", "b1")
    customers = silver.customers(spark.read.format("delta").load(str(lake / "bronze/customers")), [PLACEHOLDER])
    path = str(lake / "silver/customers")
    customers.write.format("delta").save(path)

    env = {"RETAILPULSE_LAKE": str(lake), "RETAILPULSE_DUCKDB": str(tmp_path / "wh.duckdb")}
    dbt = [str(Path(sys.executable).parent / "dbt"), "snapshot", "--project-dir", str(ROOT / "warehouse"),
           "--profiles-dir", str(ROOT / "warehouse")]
    run = lambda: subprocess.run(dbt, env={**__import__("os").environ, **env}, capture_output=True, text=True)  # noqa: E731
    assert run().returncode == 0

    # A customer leaves the club: a new Delta version of silver customers, then a second snapshot.
    changed = customers.withColumn("club_member_status",
                                   F.when(F.col("customer_id").startswith("a"), "LEFT CLUB").otherwise(F.col("club_member_status")))
    changed.write.format("delta").mode("overwrite").save(path)
    assert run().returncode == 0

    con = duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True)
    rows = con.execute("select customer_id, club_member_status, dbt_valid_to is null as current "
                       "from customers_snapshot order by customer_id, dbt_valid_from").fetchall()
    history = [(status, current) for cid, status, current in rows if cid.startswith("a")]
    assert history == [("ACTIVE", False), ("LEFT CLUB", True)]  # old version closed, new one current
    assert sum(1 for cid, _, _ in rows if not cid.startswith("a")) == 2  # unchanged customers keep one version
