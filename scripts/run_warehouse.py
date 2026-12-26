"""Build the star schema with dbt, run its tests, then run the OLAP queries.

Usage (from the repo root, after scripts/run_silver.py):
    python scripts/run_warehouse.py --lake <lakehouse folder> --duckdb <warehouse file> --out <results folder>

Writes <out>/warehouse_summary.json (table sizes and every dbt test result),
<out>/olap/<query>.csv for each analysis in warehouse/analyses/, and the Tableau extracts
(analyses named tableau_*) to <out>/tableau/.
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = ROOT / "warehouse"


def dbt(*args: str) -> int:
    """Run dbt in its own process (it keeps its DuckDB connection open until it exits)."""
    import subprocess

    exe = Path(sys.executable).parent / "dbt"
    cmd = [str(exe), *args, "--project-dir", str(WAREHOUSE), "--profiles-dir", str(WAREHOUSE)]
    return subprocess.run(cmd).returncode


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--duckdb", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--memory", default="2GB", help="DuckDB memory limit")
    args = parser.parse_args()
    os.environ.update(RETAILPULSE_LAKE=str(Path(args.lake).resolve()), RETAILPULSE_DUCKDB=str(Path(args.duckdb).resolve()),
                      RETAILPULSE_DUCKDB_MEMORY=args.memory)

    start = time.time()
    dbt("build")
    seconds = {"dbt_build": round(time.time() - start, 1)}
    run = json.loads((WAREHOUSE / "target/run_results.json").read_text())
    results = [{"node": r["unique_id"], "status": r["status"], "failures": r.get("failures"),
                "seconds": round(r["execution_time"], 2)} for r in run["results"]]
    dbt("compile", "--select", "path:analyses")

    import duckdb

    con = duckdb.connect(args.duckdb, read_only=True)
    tables = ["dim_date", "dim_customer", "dim_article", "dim_channel", "fact_sales"]
    summary = {"rows": {t: con.execute(f"select count(*) from {t}").fetchone()[0] for t in tables},
               "fact_totals": dict(zip(("lines", "units", "revenue", "bulk_lines"),
                                       con.execute("select count(*), sum(quantity), sum(revenue), "
                                               "count(*) filter (where is_bulk_line) from fact_sales").fetchone())),
               "dbt": {"passed": sum(r["status"] in ("pass", "success") for r in results),
                       "warned": sum(r["status"] == "warn" for r in results),
                       "failed": sum(r["status"] in ("fail", "error") for r in results), "results": results}}
    start = time.time()
    for sql_file in sorted((WAREHOUSE / "target/compiled/retailpulse/analyses").glob("*.sql")):
        df = con.execute(sql_file.read_text()).df()
        folder = args.out / ("tableau" if sql_file.stem.startswith("tableau_") else "olap")  # dashboard extracts apart
        folder.mkdir(parents=True, exist_ok=True)
        df.to_csv(folder / f"{sql_file.stem}.csv", index=False)
        print(f"\n== {sql_file.stem} ({len(df)} rows)\n{df.head(12).to_string(index=False)}")
    seconds["olap"] = round(time.time() - start, 1)
    summary["seconds"] = seconds
    (args.out / "warehouse_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "dbt"} | {"dbt": {k: v for k, v in summary["dbt"].items()
                                                                                 if k != "results"}}, indent=2, default=str))
    if summary["dbt"]["failed"]:
        raise SystemExit(f"{summary['dbt']['failed']} dbt nodes failed")


if __name__ == "__main__":
    main()
