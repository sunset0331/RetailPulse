"""
Kaggle CPU kernel: rebuild bronze and silver from H&M's files, then run the Phase 2 mining.

Inputs: the competition data (h-and-m-personalized-fashion-recommendations) and the code
dataset <owner>/retailpulse-src (kaggle/package_code.sh, one commit, in COMMIT).

It runs the lakehouse kernel's runner (kaggle/lakehouse/run.py) from the code dataset with
different steps, so both kernels set up Python, Java and the data the same way. Outputs in
/kaggle/working/out: bronze_profile.json, silver_profile.json, mining/ (one folder per
step, plus mining.json), run.json, pip_freeze.txt.
"""

import glob
import runpy
import tarfile

STEPS = ("bronze", "silver", "mining")
# Which run_mining.py steps to run; None runs them all. Steps whose results are already
# committed can be left out: each one reads only the silver tables, so they do not depend
# on each other.
MINING_STEPS = "recommend"
RUNNER = "kaggle/lakehouse/run.py"


def runner() -> str:
    hits = glob.glob(f"/kaggle/input/**/{RUNNER}", recursive=True)   # Kaggle unpacks archives on upload
    if hits:
        return hits[0]
    tars = glob.glob("/kaggle/input/**/retailpulse-src.tar.gz", recursive=True)
    if not tars:
        raise SystemExit("Code dataset not found: attach <owner>/retailpulse-src.")
    with tarfile.open(tars[0]) as t:
        t.extract(RUNNER, "/tmp/runner", filter="data")
    return f"/tmp/runner/{RUNNER}"


if __name__ == "__main__":
    runpy.run_path(runner())["main"](steps=STEPS, mining_steps=MINING_STEPS)
