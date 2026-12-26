"""The Spark session writes Delta tables with the features the lakehouse relies on."""


def test_delta_merge_and_time_travel(spark, tmp_path):
    path = str(tmp_path / "articles")
    spark.createDataFrame([(1, "Jersey"), (2, "Trousers")], "article_id INT, product_type STRING") \
        .write.format("delta").save(path)

    from delta.tables import DeltaTable

    updates = spark.createDataFrame([(2, "Shorts"), (3, "Dress")], "article_id INT, product_type STRING")
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(updates.alias("u"), "t.article_id = u.article_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    now = {r.article_id: r.product_type for r in spark.read.format("delta").load(path).collect()}
    before = {r.article_id: r.product_type for r in
              spark.read.format("delta").option("versionAsOf", 0).load(path).collect()}
    assert now == {1: "Jersey", 2: "Shorts", 3: "Dress"}
    assert before == {1: "Jersey", 2: "Trousers"}


def test_delta_rejects_a_mismatched_schema(spark, tmp_path):
    import pytest

    path = str(tmp_path / "t")
    spark.createDataFrame([(1,)], "x INT").write.format("delta").save(path)
    with pytest.raises(Exception):
        spark.createDataFrame([("a",)], "y STRING").write.format("delta").mode("append").save(path)


def test_duckdb_reads_the_delta_log_not_stale_files(spark, tmp_path):
    """Why the warehouse reads silver with delta_scan: an overwrite leaves the old Parquet files
    on disk, and only the transaction log says which files are current."""
    import duckdb

    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], "id INT, v STRING").write.format("delta").save(path)
    spark.createDataFrame([(3, "c")], "id INT, v STRING").write.format("delta").mode("overwrite").save(path)

    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    current = con.execute(f"SELECT id FROM delta_scan('{path}') ORDER BY id").fetchall()
    every_file = con.execute(f"SELECT id FROM read_parquet('{path}/*.parquet') ORDER BY id").fetchall()
    assert current == [(3,)]
    assert every_file == [(1,), (2,), (3,)]  # the replaced rows are still on disk
