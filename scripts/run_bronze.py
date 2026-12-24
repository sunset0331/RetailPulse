"""Load the three H&M files into bronze Delta tables, then profile the transactions.

Usage (from the repo root):
    python scripts/run_bronze.py --raw <folder with the CSVs> --lake <lakehouse folder> --out <results folder>

Writes <lake>/bronze/{transactions,customers,articles} and <out>/bronze_profile.json.
"""

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from retailpulse import bronze, profile  # noqa: E402
from retailpulse.spark import session  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--raw", required=True)
    parser.add_argument("--lake", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="4g", help="Spark driver memory")
    args = parser.parse_args()

    spark = session("retailpulse-bronze", memory=args.memory)
    batch = uuid.uuid4().hex[:12]
    timings, counts = {}, {}
    for name in ("articles", "customers", "transactions"):
        start = time.time()
        counts[name] = bronze.load(spark, args.raw, f"{args.lake}/bronze", name, batch)
        timings[name] = round(time.time() - start, 1)
        print(f"bronze.{name}: {counts[name]:,} rows in {timings[name]} s", flush=True)

    read = lambda n: spark.read.format("delta").load(f"{args.lake}/bronze/{n}")  # noqa: E731
    start = time.time()
    prof = profile.transactions(spark, read("transactions"), read("customers"), read("articles"))
    timings["profile"] = round(time.time() - start, 1)
    args.out.mkdir(parents=True, exist_ok=True)
    result = {"batch_id": batch, "rows": counts, "seconds": timings, "cores": os.cpu_count(),
              "spark": spark.version, "transactions": prof}
    (args.out / "bronze_profile.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
