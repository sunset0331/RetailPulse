"""
Delta Lake features, shown on the lakehouse's own tables.

  incremental load   months loaded one at a time with replaceWhere; reloading a month
                     replaces it, so a retry cannot duplicate rows (idempotent)
  time travel        every write is a version; any version can be read back
  history            the transaction log records each operation and its metrics
  schema             enforcement rejects an append whose columns do not match;
                     evolution (mergeSchema) adds the new column on purpose
  MERGE              update matching rows and insert new ones in one atomic operation
  OPTIMIZE / ZORDER  compact many small files into fewer large ones, and cluster rows by
                     a column so a filter on it can skip files using per-file statistics
"""

from __future__ import annotations

import time
from typing import Dict, Iterable


def _history(spark, path: str):
    from delta.tables import DeltaTable

    return DeltaTable.forPath(spark, path).history().orderBy("version")


def incremental_replay(spark, bronze_tx, path: str, months: Iterable[str], reload: str) -> Dict:
    """Load `months` one by one into a fresh table at `path`, then reload `reload`."""
    from retailpulse import bronze

    months = list(months)
    loaded = {m: bronze.load_month(spark, bronze_tx, path.rsplit("/", 1)[0], m, f"replay-{m}") for m in months}
    before = spark.read.format("delta").load(path).count()
    bronze.load_month(spark, bronze_tx, path.rsplit("/", 1)[0], reload, "replay-again")
    after = spark.read.format("delta").load(path).count()
    versions = {int(r.version): spark.read.format("delta").option("versionAsOf", r.version).load(path).count()
                for r in _history(spark, path).select("version").collect()}
    ops = [(int(r.version), r.operation, (r.operationParameters or {}).get("predicate"))
           for r in _history(spark, path).select("version", "operation", "operationParameters").collect()]
    return {"rows_loaded_per_month": loaded, "rows_before_reload": before, "rows_after_reload": after,
            "reload_is_idempotent": before == after, "rows_by_version": versions, "history": ops}


def schema_enforcement_and_evolution(spark, customers, path: str) -> Dict:
    from pyspark.sql import functions as F

    base = customers.limit(1000)
    base.write.format("delta").mode("overwrite").save(path)
    extra = customers.limit(10).withColumn("loyalty_tier", F.lit("GOLD"))
    try:
        extra.write.format("delta").mode("append").save(path)
        enforced, error = False, None
    except Exception as e:  # AnalysisException: schema mismatch
        enforced, error = True, type(e).__name__
    extra.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
    after = spark.read.format("delta").load(path)
    return {"append_with_new_column_rejected": enforced, "error": error,
            "column_added_with_mergeSchema": "loyalty_tier" in after.columns,
            "rows_after": after.count(), "old_rows_have_null_tier": after.where("loyalty_tier is null").count()}


def merge_upsert(spark, path: str, updates) -> Dict:
    """MERGE `updates` into the table at `path` on customer_id; return Delta's operation metrics."""
    from delta.tables import DeltaTable

    (DeltaTable.forPath(spark, path).alias("t")
     .merge(updates.alias("u"), "t.customer_id = u.customer_id")
     .whenMatchedUpdate(set={"club_member_status": "u.club_member_status"})
     .whenNotMatchedInsertAll()
     .execute())
    last = _history(spark, path).orderBy("version", ascending=False).first()
    m = last.operationMetrics
    return {"operation": last.operation, "rows_updated": int(m["numTargetRowsUpdated"]),
            "rows_inserted": int(m["numTargetRowsInserted"])}


def optimize_zorder(spark, path: str, column: str, value: str) -> Dict:
    """Compact the table and cluster it by `column`; time a lookup on `column` before and after."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    def files() -> int:
        return spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().numFiles

    def lookup() -> float:
        start = time.time()
        spark.read.format("delta").load(path).where(F.col(column) == value).count()
        return round(time.time() - start, 2)

    before_files, before_s = files(), lookup()
    result = DeltaTable.forPath(spark, path).optimize().executeZOrderBy(column).first()
    return {"files_before": before_files, "files_after": files(), "lookup_seconds_before": before_s,
            "lookup_seconds_after": lookup(), "files_removed": int(result.metrics.numFilesRemoved),
            "files_added": int(result.metrics.numFilesAdded)}
