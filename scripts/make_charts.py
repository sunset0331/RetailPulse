"""Draw the README charts from the warehouse's analysis tables and the experiment and mining results.

Usage (from the repo root):
    python scripts/make_charts.py                       # outputs/warehouse/olap -> outputs/charts
    python scripts/make_charts.py --only weekly_sales   # one chart

Chart definitions live in src/retailpulse/charts.py.
"""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from retailpulse import charts  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tables", type=Path, default=ROOT / "outputs/warehouse/olap")
    parser.add_argument("--concepts", type=Path, default=ROOT / "outputs/concepts")
    parser.add_argument("--mining", type=Path, default=ROOT / "outputs/mining")
    parser.add_argument("--out", type=Path, default=ROOT / "outputs/charts")
    parser.add_argument("--only", nargs="+", choices=sorted(charts.CHARTS))
    args = parser.parse_args()
    charts.CONCEPTS_DIR = args.concepts
    charts.MINING_DIR = args.mining
    for name, path in charts.draw_all(args.tables, args.out, args.only).items():
        print(f"wrote {path}" if path else f"skipped {name} (not enough data)")


if __name__ == "__main__":
    main()
