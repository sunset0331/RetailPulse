"""The big-data experiments run and report the machine-independent facts."""

from retailpulse import bronze, concepts, silver
from fixtures import write_raw


def _silver(spark, tmp_path):
    raw, lake = write_raw(tmp_path / "raw"), tmp_path / "lake"
    for name in ("articles", "transactions"):
        bronze.load(spark, str(raw), str(lake / "bronze"), name, "b1")
    read = lambda n: spark.read.format("delta").load(str(lake / "bronze" / n))  # noqa: E731
    silver.transactions(read("transactions")).write.format("delta").partitionBy("year_month").save(str(lake / "silver/tx"))
    return spark.read.format("delta").load(str(lake / "silver/tx")), silver.articles(read("articles")), str(lake / "silver/tx")


def test_partition_filter_reads_one_month(spark, tmp_path):
    tx, _, path = _silver(spark, tmp_path)
    out = concepts.partition_pruning(spark, path, month="2018-09")
    assert out["rows"] == 1 and out["same_rows_other_filter"]
    assert out["files_read_with_partition_filter"] < out["files_read_without"] == 3
    assert out["partition_filter_in_plan"]


def test_broadcast_join_changes_the_plan_not_the_answer(spark, tmp_path):
    tx, articles, _ = _silver(spark, tmp_path)
    out = concepts.broadcast_join(spark, tx, articles)
    assert out["plan_without_broadcast"] == "SortMergeJoin" and out["plan_with_broadcast"] == "BroadcastHashJoin"
    assert out["same_result"]


def test_mapreduce_counts_baskets_and_pairs(spark, tmp_path):
    tx, articles, _ = _silver(spark, tmp_path)
    out = concepts.mapreduce_cooccurrence(spark, tx, articles)
    assert out["baskets"] == 3 and out["product_types"] == 2 and out["distinct_pairs"] == 0  # one type per basket


def test_skew_aqe_and_caching_report(spark, tmp_path):
    tx, _, _ = _silver(spark, tmp_path)
    skew = concepts.skew_and_salting(spark, tx, partitions=4, salt=2)
    assert skew["top_article_lines"] == 2 and skew["without_salt"]["max"] >= 1
    aqe = concepts.aqe_coalescing(spark, tx)
    assert aqe["output_partitions_aqe_on"] <= aqe["output_partitions_aqe_off"] == aqe["configured_shuffle_partitions"]
    assert set(concepts.caching(spark, tx)) == {"seconds_two_queries_uncached", "seconds_two_queries_cached"}
