"""
Kaggle CPU kernel: H&M's files through the lakehouse (bronze, silver) into the warehouse.

Inputs: the competition data (h-and-m-personalized-fashion-recommendations) and the
code dataset <owner>/retailpulse-src (kaggle/package_code.sh, one commit, in COMMIT).

Environment: a clean Python 3.12 virtual environment (uv) with requirements.txt, the
same pins as the laptop; Java 17 from apt if the image has no Java 17 or later.
Outputs in /kaggle/working/out: bronze_profile.json, silver_profile.json,
warehouse_summary.json (table sizes and every dbt test), olap/*.csv, concepts/ (Spark and Delta
experiments, MapReduce co-occurrence), mining/ (Phase 2), run.json, pip_freeze.txt. The Delta tables are written to /tmp/lake and not kept (they are rebuilt
from the CSVs in about 15 minutes).

The mining kernel (kaggle/mining/run.py) loads this file from the code dataset and calls
main() with its own steps, so both kernels install and run the same way.
"""

import glob
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import time

# Which steps to run. bronze, silver and warehouse rebuild everything from the CSVs (about
# 25 minutes); concepts adds the Spark and Delta experiments (about 15 minutes more);
# mining runs the Phase 2 steps on silver (the mining kernel's default).
STEPS = ("bronze", "silver", "warehouse")

CODE = "/tmp/retailpulse"
VENV = "/tmp/venv"
PY = f"{VENV}/bin/python"
OUT = "/kaggle/working/out"


def sh(cmd: str, env=None) -> None:
    print(f"\n$ {cmd}", flush=True)
    subprocess.run(cmd, shell=True, check=True, env=env, cwd=CODE if os.path.exists(CODE) else None)


def fetch_code() -> str:
    if os.path.exists(CODE):
        shutil.rmtree(CODE)
    tars = glob.glob("/kaggle/input/**/retailpulse-src.tar.gz", recursive=True)
    if tars:
        os.makedirs(CODE)
        with tarfile.open(tars[0]) as t:
            t.extractall(CODE, filter="data")
    else:  # Kaggle unpacks archives on upload
        hits = glob.glob("/kaggle/input/**/src/retailpulse/bronze.py", recursive=True)
        if not hits:
            raise SystemExit("Code dataset not found: attach <owner>/retailpulse-src.")
        shutil.copytree(os.path.dirname(os.path.dirname(os.path.dirname(hits[0]))), CODE)
    commits = glob.glob("/kaggle/input/**/COMMIT", recursive=True)
    return open(commits[0]).read().strip() if commits else "unknown"


def java_major() -> int:
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
        m = re.search(r'version "(\d+)', out)
        return int(m.group(1)) if m else 0
    except FileNotFoundError:
        return 0


def main(steps=STEPS, mining_steps=None) -> None:
    """mining_steps: comma-separated run_mining.py steps; None runs them all."""
    start = time.time()
    os.makedirs(OUT, exist_ok=True)
    commit = fetch_code()
    print(f"commit={commit} python={platform.python_version()} cpus={os.cpu_count()} java={java_major()}", flush=True)

    if java_major() < 17:
        sh("apt-get -qq update && apt-get -qq install -y openjdk-17-jre-headless > /dev/null")
    sh(f"{sys.executable} -m pip install -q uv")
    sh(f"{sys.executable} -m uv venv --clear --seed --python 3.12 {VENV}")
    sh(f"{PY} -m pip install -q -r requirements.txt")
    installed = time.time()

    raw = os.path.dirname(glob.glob("/kaggle/input/**/transactions_train.csv", recursive=True)[0])
    mem_gb = int(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30)
    memory = f"{max(mem_gb - 6, 4)}g"
    commands = {
        "bronze": f"{PY} scripts/run_bronze.py --raw {raw} --lake /tmp/lake --out {OUT} --memory {memory}",
        "silver": f"{PY} scripts/run_silver.py --lake /tmp/lake --out {OUT} --memory {memory}",
        "warehouse": f"{PY} scripts/run_warehouse.py --lake /tmp/lake --duckdb /tmp/retailpulse.duckdb --out {OUT} "
                     f"--memory {max(mem_gb - 8, 4)}GB",
        "concepts": f"{PY} scripts/run_concepts.py --lake /tmp/lake --out {OUT}/concepts --memory {memory}",
        "mining": f"{PY} scripts/run_mining.py --lake /tmp/lake --out {OUT}/mining --memory {memory}"
                  + (f" --steps {mining_steps}" if mining_steps else ""),
    }
    for step in steps:
        sh(commands[step])
    sh(f"{PY} -m pip freeze > {OUT}/pip_freeze.txt")
    with open(f"{OUT}/run.json", "w") as f:
        json.dump({"commit": commit, "steps": list(steps), "java": java_major(), "ram_gb": mem_gb, "cpus": os.cpu_count(),
                   "install_minutes": round((installed - start) / 60, 1),
                   "total_minutes": round((time.time() - start) / 60, 1)}, f, indent=2)
    print(f"done in {(time.time() - start) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main()
