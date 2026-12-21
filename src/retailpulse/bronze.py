"""
Bronze layer: the source files as they arrived, in Delta tables, with lineage columns.

Bronze keeps the raw values. Every column is read as a string, which:
  - keeps what the file says (article ids such as "0108775015" keep their leading zero);
  - avoids schema inference, which would read the 3.5 GB transactions file an extra time;
  - leaves typing and cleaning to the silver layer, where the rules are written down.

Each row gets lineage columns: the file it came from, when it was loaded and the load's
batch id. Transactions are partitioned by month (`year_month`, from `t_dat`), so a
month can be reloaded on its own: `load_month` overwrites exactly that partition, which
makes reloading idempotent (loading the same month twice leaves one copy).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Tuple


@dataclass(frozen=True)
class Source:
    name: str
    file: str
    key: Tuple[str, ...]
    partition: Optional[str] = None


SOURCES = {
    "transactions": Source("transactions", "transactions_train.csv", key=(), partition="year_month"),
    "customers": Source("customers", "customers.csv", key=("customer_id",)),
    "articles": Source("articles", "articles.csv", key=("article_id",)),
}


def read_raw(spark, path: str):
    """A CSV with a header, every column as a string."""
    return (spark.read.option("header", True).option("inferSchema", False)
            .option("multiLine", False).option("escape", '"').csv(path))


def with_lineage(df, source: Source, batch_id: str):
    from pyspark.sql import functions as F

    out = (df.withColumn("_source_file", F.lit(source.file))
           .withColumn("_ingested_at", F.current_timestamp())
           .withColumn("_batch_id", F.lit(batch_id)))
    if source.partition == "year_month":
        out = out.withColumn("year_month", F.substring("t_dat", 1, 7))
    return out


def write(df, path: str, source: Source) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if source.partition:
        writer = writer.partitionBy(source.partition)
    writer.save(path)


def load(spark, raw_dir: str, bronze_dir: str, name: str, batch_id: str) -> int:
    """Load one source file into its bronze table, replacing it. Returns the row count."""
    source = SOURCES[name]
    df = with_lineage(read_raw(spark, f"{raw_dir}/{source.file}"), source, batch_id)
    write(df, f"{bronze_dir}/{name}", source)
    return spark.read.format("delta").load(f"{bronze_dir}/{name}").count()


def load_month(spark, raw_df, bronze_dir: str, year_month: str, batch_id: str) -> int:
    """Load one month of transactions, replacing only that month's partition (idempotent)."""
    from pyspark.sql import functions as F

    source = SOURCES["transactions"]
    month = with_lineage(raw_df, source, batch_id).where(F.col("year_month") == year_month)
    (month.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"year_month = '{year_month}'")
     .partitionBy("year_month").save(f"{bronze_dir}/transactions"))
    return month.count()
