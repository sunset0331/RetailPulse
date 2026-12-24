"""
Charts of the warehouse results, as static PNGs for the README.

Colours come from a validated palette:
  - categorical slots in a fixed order, so an entity keeps its colour (channel 1 is
    always slot 1, channel 2 slot 2);
  - one blue ramp for magnitude (heatmaps);
  - blue and red for growth and decline, with zero as the neutral line.
Each chart has one y-axis: two measures get two panels, never a second scale. Text uses
the ink colours, not series colours, and gridlines and axes stay quiet.

Every chart function takes the folder of analysis tables (warehouse/analyses results)
and an output folder, and returns the PNG it wrote, or None when the data cannot support
the chart (a small sample, for example).
"""

from __future__ import annotations

from pathlib import Path
from typing import Callable, Dict, Optional

SLOT = ["#257de0", "#f47230", "#00b894", "#f2a600"]   # categorical slots 1-4
BLUE_RAMP = ["#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"]
UP, DOWN = "#257de0", "#ec4647"                        # diverging poles
INK, INK_2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

CHARTS: Dict[str, Callable] = {}


def chart(fn: Callable) -> Callable:
    """Register a chart function under its name."""
    CHARTS[fn.__name__] = fn
    return fn


def pyplot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "figure.facecolor": "white", "axes.facecolor": "white", "savefig.facecolor": "white",
        "font.family": "sans-serif", "font.size": 9, "text.color": INK,
        "axes.edgecolor": AXIS, "axes.labelcolor": INK_2, "axes.titlesize": 10, "axes.titleweight": "bold",
        "axes.titlecolor": INK, "axes.titlelocation": "left", "axes.grid": True, "grid.color": GRID,
        "grid.linewidth": 0.6, "axes.spines.top": False, "axes.spines.right": False,
        "xtick.color": INK_2, "ytick.color": INK_2, "legend.frameon": False, "lines.linewidth": 2,
    })
    return plt


def save(fig, path: Path) -> Path:
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    import matplotlib.pyplot as plt

    plt.close(fig)
    return path


def draw_all(tables: Path, out: Path, names: Optional[list] = None) -> Dict[str, Optional[Path]]:
    out.mkdir(parents=True, exist_ok=True)
    return {name: CHARTS[name](tables, out) for name in (names or CHARTS)}
