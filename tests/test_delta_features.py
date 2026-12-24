"""Delta Lake features on fixture tables."""

from retailpulse import bronze, delta_features as D, silver
from fixtures import PLACEHOLDER, write_raw


def _bronze(spark, tmp_path, name):
    raw = write_raw(tmp_path / "raw")
    bronze.load(spark, str(raw), str(tmp_path / "bronze"), name, "b1")
    return spark.read.format("delta").load(str(tmp_path / "bronze" / name))


def test_months_load_one_at_a_time_and_reloading_is_idempotent(spark, tmp_path):
    tx = _bronze(spark, tmp_path, "transactions")
    out = D.incremental_replay(spark, tx, str(tmp_path / "replay/transactions"), ["2018-09", "2018-10"], reload="2018-09")
    assert out["rows_loaded_per_month"] == {"2018-09": 2, "2018-10": 1}
    assert out["reload_is_idempotent"] and out["rows_after_reload"] == 3
    assert out["rows_by_version"] == {0: 2, 1: 3, 2: 3}  # time travel: each load is a version
    assert all(op == "WRITE" for _, op, _ in out["history"])


def test_schema_is_enforced_then_evolved_on_purpose(spark, tmp_path):
    customers = silver.customers(_bronze(spark, tmp_path, "customers"), [PLACEHOLDER])
    out = D.schema_enforcement_and_evolution(spark, customers, str(tmp_path / "evolve"))
    assert out["append_with_new_column_rejected"] and out["column_added_with_mergeSchema"]
    assert out["rows_after"] == 6 and out["old_rows_have_null_tier"] == 3


def test_merge_updates_and_inserts_in_one_operation(spark, tmp_path):
    customers = silver.customers(_bronze(spark, tmp_path, "customers"), [PLACEHOLDER])
    path = str(tmp_path / "cust")
    customers.write.format("delta").save(path)
    from pyspark.sql import functions as F

    updates = customers.where(F.col("customer_id").startswith("a")).withColumn("club_member_status", F.lit("LEFT CLUB")) \
        .unionByName(customers.where(F.col("customer_id").startswith("c")).withColumn("customer_id", F.lit("z" * 64)))
    out = D.merge_upsert(spark, path, updates)
    assert out == {"operation": "MERGE", "rows_updated": 1, "rows_inserted": 1}


def test_optimize_compacts_files(spark, tmp_path):
    tx = _bronze(spark, tmp_path, "transactions")
    path = str(tmp_path / "many")
    silver.transactions(tx).repartition(3).write.format("delta").save(path)  # several small files
    out = D.optimize_zorder(spark, path, "customer_id", "a" * 64)
    assert out["files_after"] < out["files_before"] and out["files_removed"] == out["files_before"]
