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

SLOT = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]   # categorical slots 1-5, fixed order
BLUE_RAMP = ["#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"]
UP, DOWN = "#257de0", "#ec4647"                        # diverging poles
INK, INK_2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

CHARTS: Dict[str, Callable] = {}
CONCEPTS_DIR = Path(__file__).resolve().parents[2] / "outputs" / "concepts"   # Spark and Delta experiment results
MINING_DIR = Path(__file__).resolve().parents[2] / "outputs" / "mining"       # Phase 2 results, one folder per step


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
        "axes.titlecolor": INK, "axes.titlelocation": "left", "axes.grid": True, "axes.axisbelow": True, "grid.color": GRID,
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


@chart
def weekly_sales(tables: Path, out: Path) -> Optional[Path]:
    """Weekly revenue and channel 2's share of it, as two panels (two measures, two axes)."""
    import pandas as pd

    w = pd.read_csv(tables / "business_weekly_sales.csv", parse_dates=["retail_week_start"])
    w = w[w.full_week] if w.full_week.any() else w
    if len(w) < 2:
        return None
    plt = pyplot()
    fig, (a, b) = plt.subplots(2, 1, figsize=(8, 5.2), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
    a.plot(w.retail_week_start, w.revenue, color=SLOT[0])
    a.set_title("Weekly revenue (H&M's scaled prices), full retail weeks, Wednesday to Tuesday")
    a.set_ylim(bottom=0)
    peak = w.loc[w.revenue.idxmax()]
    a.annotate(f"peak: week of {peak.retail_week_start:%d %b %Y}", (peak.retail_week_start, peak.revenue),
               xytext=(8, -2), textcoords="offset points", color=INK_2, fontsize=8)
    b.plot(w.retail_week_start, 100 * w.channel_2_share, color=SLOT[0])
    b.set_title("Share of revenue through channel 2 (%)")
    only_2 = w[w.channel_2_share >= 0.999]
    if len(only_2) >= 2:  # weeks with channel 1 near zero (spring 2020)
        start, end = only_2.retail_week_start.min(), only_2.retail_week_start.max() + pd.Timedelta(6, unit="D")
        b.axvspan(start, end, color="#efefef", zorder=0)
        b.annotate(f"{start:%d %b} to {end:%d %b %Y}:\nover 99.9 % through channel 2", (end, 100),
                   xytext=(6, -14), textcoords="offset points", color=INK_2, fontsize=8, va="top")
    fig.autofmt_xdate()
    return save(fig, out / "weekly_sales.png")


@chart
def product_hierarchy(tables: Path, out: Path) -> Optional[Path]:
    """Revenue by index group, then the ten largest sections (drill-down from the roll-up query)."""
    import pandas as pd

    r = pd.read_csv(tables / "olap_rollup_product_hierarchy.csv")
    groups = r[r.level == "index group"].sort_values("revenue", ascending=False)
    sections = r[r.level == "section"].nlargest(10, "revenue").iloc[::-1]
    if groups.empty:
        return None
    colour = {g: SLOT[i] if i < len(SLOT) else "#9c9c9c" for i, g in enumerate(groups.index_group_name)}
    plt = pyplot()
    fig, (a, b) = plt.subplots(2, 1, figsize=(8, 6.2), gridspec_kw={"height_ratios": [len(groups), len(sections)]})
    g = groups.iloc[::-1]
    a.barh(g.index_group_name, g.revenue, color=[colour[x] for x in g.index_group_name], height=0.6,
           edgecolor="white", linewidth=2)
    for y, (rev, share) in enumerate(zip(g.revenue, g.share_of_level)):
        a.text(rev, y, f"  {share:.0%}", va="center", color=INK, fontsize=8)
    a.set_title("Revenue by index group (share of all revenue)")
    a.set_xlim(right=groups.revenue.max() * 1.12)
    b.barh(sections.section_name, sections.revenue, color=[colour.get(x, "#9c9c9c") for x in sections.index_group_name],
           height=0.6, edgecolor="white", linewidth=2)
    for y, (rev, share) in enumerate(zip(sections.revenue, sections.share_of_level)):
        b.text(rev, y, f"  {share:.0%}", va="center", color=INK, fontsize=8)
    b.set_title("Ten largest sections, coloured by index group (share of all revenue)")
    b.set_xlim(right=sections.revenue.max() * 1.15)
    for ax in (a, b):
        ax.grid(axis="y", visible=False)
        ax.set_xlabel("revenue (H&M's scaled prices)")
    return save(fig, out / "product_hierarchy.png")


@chart
def channel_by_age(tables: Path, out: Path) -> Optional[Path]:
    """Revenue per customer by age band, side by side for the two channels (from the cube query)."""
    import pandas as pd

    c = pd.read_csv(tables / "olap_cube_channel_age.csv")
    c = c[(c.grouping_id == 0) & (c.age_band != "UNKNOWN")]
    if c.empty:
        return None
    bands = sorted(c.age_band.unique(), key=lambda b: int(b.split("-")[0].rstrip("+")))
    plt = pyplot()
    fig, ax = plt.subplots(figsize=(8, 3.6))
    width = 0.38
    for i, ch in enumerate(["Channel 1", "Channel 2"]):
        vals = c[c.channel == ch].set_index("age_band").reindex(bands).revenue_per_customer
        xs = [x + (i - 0.5) * width for x in range(len(bands))]
        ax.bar(xs, vals, width=width, color=SLOT[i], label=ch, edgecolor="white", linewidth=2)
    ax.set_xticks(range(len(bands)), bands)
    ax.set_xlabel("age band")
    ax.set_ylabel("revenue per customer")
    ax.set_title("Revenue per customer by age band and channel, over two years")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper right")
    return save(fig, out / "channel_by_age.png")


@chart
def cohort_retention(tables: Path, out: Path) -> Optional[Path]:
    """Share of each monthly cohort buying again, 1 to 12 months after the first purchase (one blue ramp)."""
    import pandas as pd
    from matplotlib.colors import LinearSegmentedColormap

    c = pd.read_csv(tables / "business_cohort_retention.csv")
    c = c[(c.months_since_first >= 1) & (c.months_since_first <= 12)]
    if c.empty:
        return None
    grid = c.pivot(index="cohort", columns="months_since_first", values="retention") * 100
    plt = pyplot()
    fig, ax = plt.subplots(figsize=(8, 0.28 * len(grid) + 1.6))
    im = ax.imshow(grid.values, cmap=LinearSegmentedColormap.from_list("blue", BLUE_RAMP), aspect="auto")
    ax.set_xticks(range(grid.shape[1]), grid.columns)
    ax.set_yticks(range(grid.shape[0]), grid.index)
    ax.set_xlabel("months since the first purchase in the data")
    ax.set_title("Share of each monthly cohort buying again (%)")
    ax.grid(False)
    fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    fig.text(0.01, 0.01, "The data starts on 20 Sep 2018, so the first cohorts also hold long-standing customers seen for "
             "the first time,\nnot only new ones. The last cell of each row is a partial month (the data ends on 22 Sep 2020).",
             color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "cohort_retention.png", dpi=160)
    plt.close(fig)
    return out / "cohort_retention.png"


@chart
def rfm_segments(tables: Path, out: Path) -> Optional[Path]:
    """Each RFM segment's share of customers next to its share of revenue."""
    import pandas as pd

    s = pd.read_csv(tables / "business_rfm_segments.csv")
    if s.empty:
        return None
    plt = pyplot()
    fig, ax = plt.subplots(figsize=(8, 3.6))
    width = 0.38
    for i, (col, label) in enumerate([("share_of_customers", "share of customers"), ("share_of_revenue", "share of revenue")]):
        xs = [x + (i - 0.5) * width for x in range(len(s))]
        ax.bar(xs, 100 * s[col], width=width, color=SLOT[i], label=label, edgecolor="white", linewidth=2)
        if col == "share_of_revenue":  # label revenue shares; small ones are too short to read off the bar
            for x, v in zip(xs, s[col]):
                ax.text(x, 100 * v, f"{v:.0%}" if v >= 0.01 else f"{v:.1%}", ha="center", va="bottom", color=INK, fontsize=8)
    ax.set_xticks(range(len(s)), s.segment)
    ax.set_ylabel("%")
    ax.set_title("RFM segments on the last day: share of customers and of revenue")
    ax.grid(axis="x", visible=False)
    ax.legend()
    return save(fig, out / "rfm_segments.png")


@chart
def yoy_growth(tables: Path, out: Path) -> Optional[Path]:
    """Revenue growth by index group, Oct 2019 to Sep 2020 against the year before (blue up, red down)."""
    import pandas as pd

    y = pd.read_csv(tables / "business_yoy_index_group.csv").dropna(subset=["growth"]).sort_values("growth")
    if y.empty:  # the data does not cover both twelve-month periods
        return None
    plt = pyplot()
    fig, ax = plt.subplots(figsize=(8, 3.2))
    ax.barh(y.index_group_name, 100 * y.growth, color=[UP if g >= 0 else DOWN for g in y.growth], height=0.6,
            edgecolor="white", linewidth=2)
    for k, g in enumerate(y.growth):
        ax.text(100 * g, k, f" {g:+.1%} ", va="center", ha="left" if g >= 0 else "right", color=INK, fontsize=8)
    ax.axvline(0, color=AXIS, linewidth=1)
    lo, hi = 100 * y.growth.min(), 100 * y.growth.max()
    ax.set_xlim(min(lo, 0) * 1.4 - 2, max(hi, 0) * 1.4 + 2)
    ax.set_xlabel("% change in revenue")
    ax.set_title("Revenue growth by index group, Oct 2019 to Sep 2020 against Oct 2018 to Sep 2019")
    ax.grid(axis="y", visible=False)
    return save(fig, out / "yoy_growth.png")


@chart
def bought_together(tables: Path, out: Path) -> Optional[Path]:
    """Product types most often in the same basket (MapReduce counts): support as length, lift as colour."""
    import pandas as pd

    path = CONCEPTS_DIR / "cooccurrence_top_pairs.csv"
    if not path.exists():
        return None
    pairs = pd.read_csv(path).nlargest(12, "baskets").iloc[::-1]
    labels = [f"{a} + {b}" for a, b in zip(pairs.type_a, pairs.type_b)]
    plt = pyplot()
    fig, ax = plt.subplots(figsize=(8, 4.4))
    ax.barh(labels, 100 * pairs.support, color=[UP if l >= 1 else DOWN for l in pairs.lift], height=0.6,
            edgecolor="white", linewidth=2)
    for y, (sup, lift) in enumerate(zip(pairs.support, pairs.lift)):
        ax.text(100 * sup, y, f"  lift {lift:.2f}", va="center", color=INK, fontsize=8)
    ax.set_xlim(right=100 * pairs.support.max() * 1.25)
    ax.set_xlabel("% of baskets (one customer, one day) holding both")
    ax.set_title("Product types most often bought together")
    ax.grid(axis="y", visible=False)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    fig.text(0.01, 0.01, "Lift: how many times more often the pair shares a basket than chance would give. Blue: above 1 "
             "(bought together);\nred: below 1 (together less often than chance, a hint that one is bought instead of the other).",
             color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "bought_together.png", dpi=160)
    plt.close(fig)
    return out / "bought_together.png"


@chart
def spark_concepts(tables: Path, out: Path) -> Optional[Path]:
    """Each Spark and Delta experiment as without / with, one panel per measure (units differ)."""
    import json

    path = CONCEPTS_DIR / "concepts.json"
    if not path.exists():
        return None
    c = json.loads(path.read_text())
    panels = [
        ("Partition pruning: files read", "all months", "one partition",
         c["partition_pruning"]["files_read_without"], c["partition_pruning"]["files_read_with_partition_filter"], "{:.0f}"),
        ("Partition pruning: seconds", "all months", "one partition",
         c["partition_pruning"]["seconds_without"], c["partition_pruning"]["seconds_with_partition_filter"], "{:.1f}"),
        ("Join with articles: seconds", "sort-merge", "broadcast",
         c["broadcast_join"]["seconds_shuffle_join"], c["broadcast_join"]["seconds_broadcast_join"], "{:.1f}"),
        ("Two repeated queries: seconds", "recomputed", "cached",
         c["caching"]["seconds_two_queries_uncached"], c["caching"]["seconds_two_queries_cached"], "{:.1f}"),
        ("Largest shuffle partition / median", "no salt", "salted",
         c["skew_and_salting"]["without_salt"]["max_over_median"], c["skew_and_salting"]["with_salt"]["max_over_median"], "{:.2f}"),
        ("Files after OPTIMIZE", "before", "after",
         c["delta_optimize_zorder"]["files_before"], c["delta_optimize_zorder"]["files_after"], "{:.0f}"),
    ]
    plt = pyplot()
    fig, axes = plt.subplots(2, 3, figsize=(9, 5))
    for ax, (title, a_label, b_label, a, b, fmt) in zip(axes.flat, panels):
        ax.bar([0, 1], [a, b], color=SLOT[:2], width=0.6, edgecolor="white", linewidth=2)
        for x, v in zip([0, 1], [a, b]):
            ax.text(x, v, fmt.format(v), ha="center", va="bottom", color=INK, fontsize=8)
        ax.set_xticks([0, 1], [a_label, b_label])
        ax.set_title(title, fontsize=9)
        ax.set_ylim(0, max(a, b) * 1.18)
        ax.grid(axis="x", visible=False)
    fig.suptitle("Spark and Delta Lake on 28.8 million purchase lines (4 CPU cores)", x=0.01, ha="left",
                 fontsize=10, fontweight="bold", color=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(out / "spark_concepts.png", dpi=160)
    plt.close(fig)
    return out / "spark_concepts.png"


@chart
def basket_rules(tables: Path, out: Path) -> Optional[Path]:
    """What a third item adds to a rule (improvement), and year one's rules measured again on year two."""
    import json

    import numpy as np
    import pandas as pd

    summary_path, stab_path = MINING_DIR / "rules" / "rules.json", MINING_DIR / "rules" / "stability.csv"
    if not (summary_path.exists() and stab_path.exists()):
        return None
    summary = json.loads(summary_path.read_text())
    top = pd.DataFrame(summary.get("top_longer_by_improvement", [])).head(10).iloc[::-1]
    stab = pd.read_csv(stab_path).dropna(subset=["lift_year2"])
    if len(top) < 2 or len(stab) < 3:
        return None
    plt = pyplot()
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 5), gridspec_kw={"width_ratios": [3, 2]})

    y = np.arange(len(top))
    a.hlines(y, 100 * top.best_shorter_confidence, 100 * top.confidence, color=AXIS, linewidth=2, zorder=1)
    a.scatter(100 * top.best_shorter_confidence, y, s=48, color="white", edgecolors=INK_2, linewidths=1.5, zorder=2,
              label="best shorter rule")
    a.scatter(100 * top.confidence, y, s=48, color=SLOT[0], edgecolors="white", linewidths=1, zorder=3,
              label="with both items")
    for yi, (conf, gain, shorter) in enumerate(zip(top.confidence, top.improvement, top.best_shorter_rule)):
        a.text(100 * conf + 1.2, yi, f"+{100 * gain:.0f} pts over {shorter.split(' -> ')[0]} alone", va="center",
               color=INK_2, fontsize=7.5)
    a.set_yticks(y, [r.replace(" -> ", " \u2192 ") for r in top.rule])
    a.set_xlim(0, 100 * top.confidence.max() * 1.6)
    a.set_xlabel("Confidence: % of baskets with the left side that also hold the right side")
    a.set_title("Where a second item changes the prediction (FP-Growth)")
    a.legend(loc="lower right", fontsize=8)
    a.grid(axis="y", visible=False)

    same = (stab.lift_year1 > 1) == (stab.lift_year2 > 1)
    for mask, colour, name in ((same, UP, "same side of 1 both years"), (~same, DOWN, "crossed 1")):
        b.scatter(stab.lift_year1[mask], stab.lift_year2[mask], s=36, color=colour, alpha=0.55,
                  edgecolors="white", linewidths=0.6, label=f"{name} ({int(mask.sum()):,})")
    lo = float(np.nanmin([stab.lift_year1.min(), stab.lift_year2.min()])) * 0.8
    hi = float(np.nanmax([stab.lift_year1.max(), stab.lift_year2.max()])) * 1.25
    b.plot([lo, hi], [lo, hi], color=AXIS, linewidth=1, zorder=0)
    b.axhline(1, color=AXIS, linewidth=0.8, zorder=0)
    b.axvline(1, color=AXIS, linewidth=0.8, zorder=0)
    from matplotlib.ticker import NullFormatter

    ticks = [t for t in (0.2, 0.3, 0.5, 1, 2, 3, 5, 10, 20) if lo <= t <= hi]
    b.set_xscale("log")
    b.set_yscale("log")
    for axis in (b.xaxis, b.yaxis):
        axis.set_ticks(ticks, [f"{t:g}" for t in ticks])
        axis.set_minor_formatter(NullFormatter())
    b.set_xlim(lo, hi)
    b.set_ylim(lo, hi)
    b.set_xlabel("Lift in the first year")
    b.set_ylabel("Lift in the second year")
    b.set_title("Do year one's rules hold in year two?")
    b.legend(loc="upper left", fontsize=8)

    s = summary["stability"]
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.text(0.01, 0.01,
             f"Baskets: one customer's purchases on one day ({summary['baskets']['baskets']:,}), items are product types. "
             f"Left: rules in at least {100 * summary['highlight_min_support']:.1f} % of baskets, ranked by improvement "
             f"(confidence minus the best shorter rule's).\nRight: each pair once; {s['still_frequent_in_year2']:,} of "
             f"{s['rules_year1']:,} first-year rules were still frequent in the second year, rank correlation of lift "
             f"{s['lift_rank_correlation']:.2f}. The diagonal is \"no change\".", color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "basket_rules.png", dpi=160)
    plt.close(fig)
    return out / "basket_rules.png"


GROUP_NAMES = {"ladieswear": "Ladieswear", "menswear": "Menswear", "baby_children": "Baby/Children", "sport": "Sport",
               "divided": "Divided"}


def _cluster_mix(row) -> str:
    """What a cluster buys and where: its index group if one holds most of its items, and its channel."""
    shares = {name: getattr(row, f"mean_share_{key}", None) for key, name in GROUP_NAMES.items()}
    shares = {k: v for k, v in shares.items() if v is not None}
    top = max(shares, key=shares.get) if shares else None
    what = top if top and shares[top] >= 0.5 else "mixed"
    ch2 = getattr(row, "mean_channel_2_share", None)
    where = ("" if ch2 is None else ", mostly channel 2" if ch2 >= 0.8 else ", mostly channel 1" if ch2 <= 0.2
             else ", both channels")
    return what + where


@chart
def customer_segments(tables: Path, out: Path) -> Optional[Path]:
    """K-means clusters: their weight in customers and revenue, and how each splits across the RFM segments."""
    import json

    import numpy as np
    import pandas as pd
    from matplotlib.colors import LinearSegmentedColormap

    summary_path, cross_path = MINING_DIR / "segments" / "segments.json", MINING_DIR / "segments" / "kmeans_vs_rfm.csv"
    if not (summary_path.exists() and cross_path.exists()):
        return None
    summary = json.loads(summary_path.read_text())
    prof = pd.DataFrame(summary["profile"]).sort_values("segment")
    cross = pd.read_csv(cross_path, index_col=0)
    if len(prof) < 2:
        return None
    shares = cross.div(cross.sum(axis=1), axis=0)
    plt = pyplot()
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 0.62 * len(prof) + 2.6), gridspec_kw={"width_ratios": [2, 3]})

    y = np.arange(len(prof))[::-1]
    h = 0.38
    a.barh(y + h / 2, 100 * prof.share_of_customers, height=h, color=SLOT[0], label="share of customers")
    a.barh(y - h / 2, 100 * prof.share_of_revenue, height=h, color=SLOT[1], label="share of revenue")
    for yi, (c, r) in zip(y, zip(prof.share_of_customers, prof.share_of_revenue)):
        a.text(100 * c + 0.8, yi + h / 2, f"{100 * c:.0f}%", va="center", color=INK_2, fontsize=7.5)
        a.text(100 * r + 0.8, yi - h / 2, f"{100 * r:.0f}%", va="center", color=INK_2, fontsize=7.5)
    labels = [f"Cluster {int(row.segment)}: {_cluster_mix(row)}\n{row.median_recency_days:.0f} days since last buy, "
              f"{row.median_frequency:.0f} purchase days" for row in prof.itertuples()]
    a.set_yticks(y, labels, fontsize=8)
    a.set_xlim(0, 100 * max(prof.share_of_customers.max(), prof.share_of_revenue.max()) * 1.2)
    a.set_xlabel("%")
    a.set_title(f"K-means clusters (k = {summary['k']}), numbered by revenue")
    a.legend(loc="lower right", fontsize=8)
    a.grid(axis="y", visible=False)

    order = [int(s) for s in prof.segment]
    grid = shares.reindex(order)
    cmap = LinearSegmentedColormap.from_list("blue", ["#ffffff"] + BLUE_RAMP)
    b.imshow(100 * grid.to_numpy(), cmap=cmap, vmin=0, vmax=100, aspect="auto")
    for i in range(grid.shape[0]):
        for j in range(grid.shape[1]):
            v = 100 * grid.iat[i, j]
            b.text(j, i, f"{v:.0f}%", ha="center", va="center", fontsize=8, color="white" if v >= 60 else INK)
    b.set_xticks(range(grid.shape[1]), [c.replace(" or ", " or\n") for c in grid.columns], fontsize=8)
    b.set_yticks(range(grid.shape[0]), [f"Cluster {o}" for o in order], fontsize=8)
    b.grid(False)
    b.set_xticks([x - 0.5 for x in range(1, grid.shape[1])], minor=True)
    b.set_yticks([v - 0.5 for v in range(1, grid.shape[0])], minor=True)
    b.grid(which="minor", color="white", linewidth=2)
    b.tick_params(which="minor", length=0)
    for spine in b.spines.values():
        spine.set_visible(False)
    b.set_title("Each cluster's customers by Phase 1 RFM segment")

    sil = ", ".join(f"k={k}: {v:.3f}" for k, v in summary["silhouette"].items())
    check = summary.get("rfm_check")
    check_text = (" RFM rebuilt in Spark matches the dbt model's counts exactly." if check and check["all_equal"] else "")
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    fig.text(0.01, 0.01,
             f"{summary['customers']:,} customers, all history to {summary['as_of']}. Inputs: log recency, log purchase "
             f"days, log revenue, channel 2 share and index-group mix, standardised.\nSilhouette by k ({sil}); adjusted "
             f"Rand index against RFM {summary['adjusted_rand_vs_rfm']:.2f}.{check_text}", color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "customer_segments.png", dpi=160)
    plt.close(fig)
    return out / "customer_segments.png"


@chart
def repeat_purchase(tables: Path, out: Path) -> Optional[Path]:
    """Buy rate by decile of each model's ranking, and whether the predicted probabilities are right."""
    import json

    import pandas as pd

    summary_path, dec_path = MINING_DIR / "repeat" / "repeat.json", MINING_DIR / "repeat" / "deciles.csv"
    if not (summary_path.exists() and dec_path.exists()):
        return None
    summary = json.loads(summary_path.read_text())
    dec = pd.read_csv(dec_path)
    names = {"recency_rule": "Recency rule", "logistic": "Logistic regression", "gbt": "Gradient-boosted trees"}
    colours = {"recency_rule": INK_2, "logistic": SLOT[0], "gbt": SLOT[1]}
    if set(dec.model) < set(names) or dec.groupby("model").size().min() < 5:
        return None
    m = summary["metrics"]
    base = 100 * summary["base_rate"]["test"]
    plt = pyplot()
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 4.8))

    for key, label in names.items():
        d = dec[dec.model == key].sort_values("decile")
        a.plot(d.decile, 100 * d.buy_rate, color=colours[key], marker="o", markersize=5,
               label=f"{label} (ROC-AUC {m[key]['roc_auc']:.3f})", linestyle="--" if key == "recency_rule" else "-")
    a.axhline(base, color=AXIS, linewidth=1, zorder=0)
    a.text(0.7, base, f"base rate {base:.1f}%", va="bottom", color=INK_2, fontsize=7.5)
    a.set_xticks(range(1, 11), ["top\n10%"] + [str(i) for i in range(2, 10)] + ["bottom\n10%"])
    a.set_xlim(0.6, 10.4)
    a.set_xlabel("Tenth of customers, ranked by the model's score")
    a.set_ylabel("% who bought in the 28 days")
    a.set_title("Who buys again: buy rate by decile of the ranking")
    a.legend(loc="upper right", fontsize=8)

    top = 0
    for key in ("logistic", "gbt"):
        d = dec[dec.model == key].sort_values("decile")
        b.plot(100 * d.mean_score, 100 * d.buy_rate, color=colours[key], marker="o", markersize=5,
               label=f"{names[key]} (ECE {m[key]['ece']:.3f}, Brier {m[key]['brier']:.3f})")
        top = max(top, 100 * d.mean_score.max(), 100 * d.buy_rate.max())
    b.plot([0, top * 1.05], [0, top * 1.05], color=AXIS, linewidth=1, zorder=0)
    b.set_xlim(0, top * 1.05)
    b.set_ylim(0, top * 1.05)
    b.set_xlabel("Mean predicted probability in the decile, %")
    b.set_ylabel("% who actually bought")
    b.set_title("Are the probabilities right? (diagonal = perfectly calibrated)")
    b.legend(loc="upper left", fontsize=8)

    w = summary["windows"]
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.text(0.01, 0.01,
             f"Trained on features as of {w['train']['history_end']} (label: bought by {w['train']['end']}); scored once "
             f"on {summary['customers']['test']:,} customers as of {w['test']['history_end']} (label: bought by "
             f"{w['test']['end']}).\nPR-AUC: rule {m['recency_rule']['pr_auc']:.3f}, logistic {m['logistic']['pr_auc']:.3f}, "
             f"GBT {m['gbt']['pr_auc']:.3f}; a random ranking scores the base rate.", color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "repeat_purchase.png", dpi=160)
    plt.close(fig)
    return out / "repeat_purchase.png"


MODEL_NAMES = {"popularity": "Popularity", "repurchase": "Repurchase", "bought_together": "Bought together",
               "als": "ALS", "similar_text": "Similar text", "blend": "Blend"}


@chart
def recommender_results(tables: Path, out: Path) -> Optional[Path]:
    """MAP@12 of each recommender on the final week (tuning week as a marker), and by customer group."""
    import json

    import numpy as np
    import pandas as pd

    summary_path, table_path = MINING_DIR / "recommend" / "recommend.json", MINING_DIR / "recommend" / "map12.csv"
    if not (summary_path.exists() and table_path.exists()):
        return None
    summary = json.loads(summary_path.read_text())
    table = pd.read_csv(table_path)
    final = table[(table.window == "final") & (table.group == "all")].set_index("model")
    tune = table[(table.window == "tune") & (table.group == "all")].set_index("model")
    models = [m for m in MODEL_NAMES if m in final.index]
    if len(models) < 2:
        return None
    order = sorted(models, key=lambda m: final.loc[m, "map12"])
    plt = pyplot()
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 4.8), gridspec_kw={"width_ratios": [1, 1.3]})

    y = np.arange(len(order))
    a.barh(y, [final.loc[m, "map12"] for m in order], height=0.6, color=SLOT[0], label="final week (scored once)")
    a.scatter([tune.loc[m, "map12"] for m in order if m in tune.index], [i for i, m in enumerate(order) if m in tune.index],
              s=40, color="white", edgecolors=INK_2, linewidths=1.5, zorder=3, label="tuning week")
    right = max(final.map12.max(), tune.map12.max() if len(tune) else 0)
    for i, m in enumerate(order):
        end = max(final.loc[m, "map12"], tune.loc[m, "map12"] if m in tune.index else 0)
        a.text(end + right * 0.04, i, f"{final.loc[m, 'map12']:.4f}", va="center", color=INK_2, fontsize=8)
    a.set_yticks(y, [MODEL_NAMES[m] for m in order])
    a.set_xlim(0, right * 1.3)
    a.set_xlabel("MAP@12")
    a.set_title("Each recommender alone, and blended")
    a.legend(loc="lower right", fontsize=8)
    a.grid(axis="y", visible=False)

    groups = ["active", "lapsed", "new"]
    sizes = summary["results"]["final"]["group_sizes"]
    total = sum(sizes.values()) or 1
    by = table[(table.window == "final") & (table.group.isin(groups))]
    x = np.arange(len(models))
    width = 0.26
    for j, g in enumerate(groups):
        vals = [by[(by.model == m) & (by.group == g)].map12.iloc[0] if len(by[(by.model == m) & (by.group == g)]) else 0
                for m in models]
        b.bar(x + (j - 1) * width, [v if v == v else 0 for v in vals], width=width, color=SLOT[j],
              label=f"{g} ({100 * sizes.get(g, 0) / total:.0f}% of buyers)")
    b.set_xticks(x, [MODEL_NAMES[m] for m in models], rotation=20, ha="right")
    b.set_ylabel("MAP@12")
    b.set_title("By customer group, final week")
    b.legend(loc="upper center", fontsize=8)
    b.grid(axis="x", visible=False)

    w = summary["windows"]
    weights = summary["results"]["final"].get("blend_weights") or {}
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.text(0.01, 0.01,
             f"Final week {w['final']['start']} to {w['final']['end']}: {summary['results']['final']['customers']:,} buyers, "
             f"12 articles each, every list filled with popularity. Active: bought in the 4 weeks before; lapsed: earlier; "
             f"new: never.\nBlend weights, tuned on {w['tune']['start']} to {w['tune']['end']}: "
             + ", ".join(f"{MODEL_NAMES.get(k, k)} {v:g}" for k, v in weights.items()) + ".",
             color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "recommender_results.png", dpi=160)
    plt.close(fig)
    return out / "recommender_results.png"


@chart
def weekly_forecast(tables: Path, out: Path) -> Optional[Path]:
    """Total weekly units with the company-wide unusual weeks, and forecast error by horizon."""
    import json

    import pandas as pd

    d = MINING_DIR / "forecast"
    paths = [d / n for n in ("forecast.json", "weekly_departments.csv", "scores.csv", "unusual_weeks.csv")]
    if not all(p.exists() for p in paths[:3]):
        return None
    summary = json.loads(paths[0].read_text())
    weekly = pd.read_csv(paths[1], parse_dates=["week"]).groupby("week").units.sum()
    scores = pd.read_csv(paths[2])
    unusual = pd.read_csv(paths[3], parse_dates=["week"]) if paths[3].exists() and paths[3].stat().st_size > 1 else pd.DataFrame()
    if len(weekly) < 8 or scores.empty:
        return None
    plt = pyplot()
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 4.8), gridspec_kw={"width_ratios": [1.7, 1]})

    a.plot(weekly.index, weekly.values / 1e3, color=SLOT[0], linewidth=1.8)
    a.fill_between(weekly.index, weekly.values / 1e3, color=SLOT[0], alpha=0.08)
    if len(unusual):
        for _, row in unusual.iterrows():
            colour = UP if row.up >= row.down else DOWN
            y = weekly.get(row.week, None)
            if y is None:
                continue
            a.scatter([row.week], [y / 1e3], s=46, color=colour, edgecolors="white", linewidths=1.2, zorder=3)
        labelled = unusual.drop_duplicates("label")
        for k, (_, row) in enumerate(labelled.iterrows()):
            y = weekly.get(row.week, None)
            if y is None:
                continue
            text = row.label.split(" (")[0]
            a.annotate(text, (row.week, y / 1e3), xytext=(0, 14 if k % 2 == 0 else -18), textcoords="offset points",
                       ha="center", fontsize=7.5, color=INK_2)
    import matplotlib.dates as mdates

    locator = mdates.AutoDateLocator(maxticks=8)
    a.xaxis.set_major_locator(locator)
    a.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    a.set_ylabel("Units sold per week (thousands)")
    a.set_title(f"Weekly units, {summary['departments']['kept']} departments, with company-wide unusual weeks")
    a.set_ylim(bottom=0)

    names = {"naive": "Naive (last week)", "seasonal_naive": "Seasonal naive (a year ago)",
             "gradient_boosting": "Gradient boosting"}
    colours = {"naive": INK_2, "seasonal_naive": SLOT[2], "gradient_boosting": SLOT[0]}
    for model, label in names.items():
        s = scores[scores.model == model].sort_values("horizon")
        if s.empty:
            continue
        b.plot(s.horizon, 100 * s.wape, marker="o", markersize=5, color=colours[model], label=label,
               linestyle="--" if model == "naive" else "-")
    b.set_xticks(sorted(scores.horizon.unique()), [f"{h} wk" for h in sorted(scores.horizon.unique())])
    b.set_xlabel("Weeks ahead")
    b.set_ylabel("WAPE, % (lower is better)")
    b.set_title("Forecast error by horizon (last 12 origins)")
    b.legend(loc="lower right", fontsize=8)
    b.set_ylim(bottom=0)

    w = summary["weeks"]
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.text(0.01, 0.01,
             f"Retail weeks (Wednesday to Tuesday) {w['first']} to {w['last']}; departments selling in at least "
             f"{100 * summary['min_coverage']:.0f}% of weeks ({100 * (summary['departments']['share_of_units'] or 0):.1f}% "
             f"of all units). Dots: weeks where at least 10% of departments move with |robust z| >= "
             f"{summary['unusual']['z_flag']:g}\n(blue up, red down), labelled from a calendar of known events. WAPE: "
             f"total absolute error over total units, all departments and origins.", color=INK_2, fontsize=8, va="bottom")
    fig.savefig(out / "weekly_forecast.png", dpi=160)
    plt.close(fig)
    return out / "weekly_forecast.png"
