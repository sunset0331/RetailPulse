"""
A Spark session with Delta Lake, for a laptop, a Kaggle kernel or CI.

Settings, and why:
  - Delta Lake extensions and catalog: ACID tables with time travel, schema enforcement
    and MERGE, which plain Parquet does not have.
  - Adaptive query execution (AQE): Spark re-plans joins and shuffle partitions from the
    sizes it actually sees, which matters for skewed keys such as best-selling articles.
  - UTC session time zone: dates mean the same thing on every machine.
  - shuffle partitions sized to the cores: the default of 200 is for clusters, and on
    4 cores it makes hundreds of tiny tasks.
  - -Djava.security.manager=allow: on Java 23 and later, Hadoop's login code
    (Subject.getSubject) fails without it; on Java 17 and 21 it changes nothing.
  - Python workers run the driver's interpreter: otherwise Spark starts whichever
    `python3` is first on PATH, and a different minor version makes every Python
    function fail (PYTHON_VERSION_MISMATCH).
"""

from __future__ import annotations

import os
import sys
from typing import Dict, Optional


def session(app: str = "retailpulse", memory: str = "2g", cores: Optional[int] = None,
            extra: Optional[Dict[str, str]] = None):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    cores = cores or os.cpu_count() or 2
    builder = (
        SparkSession.builder.appName(app)
        .master(f"local[{cores}]")
        .config("spark.driver.memory", memory)
        .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(max(cores * 4, 8)))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
