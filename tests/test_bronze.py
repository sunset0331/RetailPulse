"""Bronze keeps the raw values, adds lineage, and reloads a month idempotently."""

from retailpulse import bronze
from fixtures import write_raw


def test_raw_values_are_kept_as_strings(spark, tmp_path):
    raw = write_raw(tmp_path / "raw")
    assert bronze.load(spark, str(raw), str(tmp_path / "bronze"), "articles", "b1") == 2
    df = spark.read.format("delta").load(str(tmp_path / "bronze/articles"))
    ids = sorted(r.article_id for r in df.collect())
    assert ids == ["0108775015", "0110065001"]  # leading zeros survive
    assert all(t == "string" for name, t in df.dtypes if not name.startswith("_"))
    assert {"_source_file", "_ingested_at", "_batch_id"} <= set(df.columns)


def test_quoted_commas_do_not_split_columns(spark, tmp_path):
    raw = write_raw(tmp_path / "raw")
    bronze.load(spark, str(raw), str(tmp_path / "bronze"), "articles", "b1")
    row = spark.read.format("delta").load(str(tmp_path / "bronze/articles")).where("article_id = '0110065001'").first()
    assert row.garment_group_name == "Under-, Nightwear" and row.detail_desc is None


def test_transactions_are_partitioned_by_month(spark, tmp_path):
    raw = write_raw(tmp_path / "raw")
    assert bronze.load(spark, str(raw), str(tmp_path / "bronze"), "transactions", "b1") == 4
    months = {r.year_month for r in spark.read.format("delta").load(str(tmp_path / "bronze/transactions")).collect()}
    assert months == {"2018-09", "2018-10", "2018-11"}
    assert (tmp_path / "bronze/transactions/year_month=2018-10").is_dir()


def test_reloading_a_month_replaces_only_that_month(spark, tmp_path):
    raw = write_raw(tmp_path / "raw")
    bronze.load(spark, str(raw), str(tmp_path / "bronze"), "transactions", "b1")
    month = bronze.read_raw(spark, str(raw / "transactions_train.csv"))
    for _ in range(2):  # twice: idempotent
        assert bronze.load_month(spark, month, str(tmp_path / "bronze"), "2018-09", "b2") == 2
    df = spark.read.format("delta").load(str(tmp_path / "bronze/transactions"))
    counts = {r.year_month: r["count"] for r in df.groupBy("year_month").count().collect()}
    batches = {r.year_month: r._batch_id for r in df.select("year_month", "_batch_id").distinct().collect()}
    assert counts == {"2018-09": 2, "2018-10": 1, "2018-11": 1}
    assert batches == {"2018-09": "b2", "2018-10": "b1", "2018-11": "b1"}
