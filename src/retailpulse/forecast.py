"""
Weekly sales per department: a forecast 1 to 4 weeks ahead, and the weeks that were unusual.

Series
  Units per department and retail week (Wednesday to Tuesday, the warehouse's dim_date and
  the competition's test week), condensed from the silver lines with Spark. The first week,
  which the data starts part-way through, is left out, and so are departments that sold in
  fewer than 90 % of weeks: too sparse to forecast week by week. The result is a few
  hundred series of about 100 weeks, so it is modelled with pandas and scikit-learn.

Backtest (rolling origin)
  Each of the last 12 weeks before the final one is an origin. From origin t, knowing weeks
  up to t only, every model predicts t+1 to t+4 (targets past the data are skipped):
    naive              the origin week's units
    seasonal naive     the same week a year earlier (52 retail weeks back)
    gradient boosting  scikit-learn's HistGradientBoostingRegressor, one model per horizon,
                       on log units: the last 4 weeks, the year-ago week and its neighbours,
                       4- and 8-week means, week of year and the department; trained on every
                       department's weeks before the origin
  Metrics, per horizon:
    WAPE   sum of |error| over sum of actual units, all departments and origins together
    MASE   mean |error| over the department's mean absolute week-to-week change in its
           history before the origin, then averaged over departments (below 1 beats a
           one-week naive forecast on average)

Unusual weeks
  For each department: log units minus the median of the 8 surrounding weeks (the week itself
  left out), divided by 1.4826 times the median absolute deviation of those differences over
  the whole series (a robust z-score, which one extreme week cannot inflate). |z| >= 3.5 flags a week.
  Weeks that many departments flag together are set against a short calendar of known
  events; a week the calendar does not explain is labelled "unexplained", not guessed at.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Dict, List, Sequence, Tuple

ORIGINS = 12
HORIZONS = (1, 2, 3, 4)
SEASON = 52
MIN_COVERAGE = 0.9
Z_FLAG = 3.5
WINDOW = 9
MODELS = ("naive", "seasonal_naive", "gradient_boosting")

# Known events, by a day inside the week they fall in. The store closures are what Phase 1
# measured: channel 2 carried over 99.9 % of revenue from 25 March to 5 May 2020.
CALENDAR: List[Tuple[date, date, str]] = [
    (date(2018, 11, 23), date(2018, 11, 23), "Black Friday"),
    (date(2019, 11, 29), date(2019, 11, 29), "Black Friday"),
    (date(2018, 12, 19), date(2018, 12, 24), "the week before Christmas"),
    (date(2019, 12, 18), date(2019, 12, 24), "the week before Christmas"),
    (date(2018, 12, 25), date(2018, 12, 31), "Christmas week"),
    (date(2019, 12, 25), date(2019, 12, 31), "Christmas week"),
    (date(2020, 3, 25), date(2020, 5, 5), "store closures (channel 2 over 99.9 % of revenue, Phase 1)"),
]


def week_start(day: date) -> date:
    """The Wednesday that starts the retail week holding `day`."""
    return day - timedelta(days=(day.weekday() - 2) % 7)


# ── series ───────────────────────────────────────────────────────────────────

def weekly(tx, articles):
    """Units and revenue per department and retail week, as a pandas frame."""
    from pyspark.sql import functions as F

    start = F.date_sub(F.col("purchase_date"), (F.dayofweek("purchase_date") - 4 + 7) % 7)   # dayofweek: Sunday = 1
    rows = (tx.join(F.broadcast(articles.select("article_id", "department_no", "department_name")), "article_id")
            .groupBy("department_no", start.alias("week"))
            .agg(F.sum("quantity").alias("units"), F.sum("revenue").alias("revenue"),
                 F.first("department_name").alias("department_name")))
    return rows.toPandas()


def complete(series, first_day: date, min_coverage: float = MIN_COVERAGE):
    """A full department x week grid (missing weeks are 0 units), without the partial first week,
    keeping departments that sold in at least `min_coverage` of the weeks."""
    import pandas as pd

    s = series.copy()
    s["week"] = pd.to_datetime(s["week"]).dt.date
    s = s[s.week > week_start(first_day)] if week_start(first_day) < first_day else s
    first, last = min(s.week), max(s.week)
    weeks = [first + timedelta(weeks=i) for i in range((last - first).days // 7 + 1)]   # every week, sold in or not
    grid = (s.pivot_table(index="department_no", columns="week", values="units", aggfunc="sum")
            .reindex(columns=weeks).fillna(0.0))
    kept = grid[(grid > 0).mean(axis=1) >= min_coverage]
    names = s.groupby("department_no")["department_name"].first()
    return kept, names.reindex(kept.index)


# ── backtest ─────────────────────────────────────────────────────────────────

def _features(log_units, t: int, h: int):
    """Feature rows for every department at origin index t, predicting t + h (log units)."""
    import numpy as np
    import pandas as pd

    X = pd.DataFrame(index=log_units.index)
    for lag in range(4):
        X[f"lag{lag}"] = log_units.iloc[:, t - lag]
    for off in (-1, 0, 1):                      # the year-ago neighbourhood of the target week
        j = t + h - SEASON + off
        X[f"year_ago{off:+d}"] = log_units.iloc[:, j] if 0 <= j <= t else np.nan
    X["mean4"] = log_units.iloc[:, t - 3:t + 1].mean(axis=1)
    X["mean8"] = log_units.iloc[:, t - 7:t + 1].mean(axis=1)
    X["week_of_year"] = pd.Timestamp(log_units.columns[min(t + h, log_units.shape[1] - 1)]).isocalendar().week
    X["department"] = pd.Categorical(log_units.index)
    return X


def backtest(grid, origins: int = ORIGINS, horizons: Sequence[int] = HORIZONS, seed: int = 42):
    """Predictions of every model for every department, origin and horizon (pandas frame)."""
    import numpy as np
    import pandas as pd
    from sklearn.ensemble import HistGradientBoostingRegressor

    log_units = np.log1p(grid)
    n = grid.shape[1]
    weeks = list(grid.columns)
    first_origin = n - 1 - origins
    rows = []
    for t in range(first_origin, n - 1):
        for h in horizons:
            if t + h >= n:
                continue
            train_X, train_y = [], []
            for s in range(8, t - h + 1):                     # every origin with a known target before t
                train_X.append(_features(log_units, s, h))
                train_y.append(log_units.iloc[:, s + h])
            model = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_leaf_nodes=31,
                                                  categorical_features="from_dtype", random_state=seed)
            model.fit(pd.concat(train_X), pd.concat(train_y))
            gbm = np.expm1(model.predict(_features(log_units, t, h))).clip(min=0)
            year_ago = t + h - SEASON
            for i, dept in enumerate(grid.index):
                actual = grid.iat[i, t + h]
                preds = {"naive": grid.iat[i, t],
                         "seasonal_naive": grid.iat[i, year_ago] if year_ago >= 0 else grid.iat[i, t],
                         "gradient_boosting": float(gbm[i])}
                scale = float(np.mean(np.abs(np.diff(grid.iloc[i, :t + 1].to_numpy())))) or 1.0
                for name, pred in preds.items():
                    rows.append({"department_no": dept, "origin": weeks[t], "target_week": weeks[t + h], "horizon": h,
                                 "model": name, "actual": float(actual), "predicted": float(pred), "scale": scale})
    return pd.DataFrame(rows)


def scores(predictions) -> "pd.DataFrame":  # noqa: F821
    """WAPE and MASE per model and horizon."""
    p = predictions.assign(abs_error=(predictions.predicted - predictions.actual).abs())
    out = []
    for (model, h), g in p.groupby(["model", "horizon"]):
        wape = g.abs_error.sum() / g.actual.sum() if g.actual.sum() else float("nan")
        mase = (g.abs_error / g.scale).groupby(g.department_no).mean().mean()
        out.append({"model": model, "horizon": int(h), "wape": round(float(wape), 4), "mase": round(float(mase), 4),
                    "forecasts": len(g)})
    import pandas as pd

    return pd.DataFrame(out).sort_values(["horizon", "model"]).reset_index(drop=True)


# ── unusual weeks ────────────────────────────────────────────────────────────

def robust_z(grid, window: int = WINDOW):
    """Robust z-score of each department-week against the median of its neighbours.

    The week itself is left out of its local median: inside the median it pulls the
    difference towards zero (often to exactly zero), which shrinks the MAD and inflates every
    z-score. At the ends of a series the window simply holds fewer neighbours.
    """
    import numpy as np
    import pandas as pd
    from numpy.lib.stride_tricks import sliding_window_view

    log_units = np.log1p(grid.to_numpy(dtype=float))
    half = window // 2
    padded = np.pad(log_units, ((0, 0), (half, half)), constant_values=np.nan)
    windows = sliding_window_view(padded, window, axis=1).copy()      # departments x weeks x window
    windows[:, :, half] = np.nan                                       # leave the week itself out
    local = np.nanmedian(windows, axis=2)
    dev = log_units - local
    mad = np.nanmedian(np.abs(dev - np.nanmedian(dev, axis=1, keepdims=True)), axis=1, keepdims=True)
    z = dev / np.where(mad > 0, 1.4826 * mad, np.nan)
    return pd.DataFrame(z, index=grid.index, columns=grid.columns)


def calendar_label(week: date) -> str:
    end = week + timedelta(days=6)
    labels = [name for start, stop, name in CALENDAR if start <= end and stop >= week]
    return "; ".join(dict.fromkeys(labels)) or "unexplained"


def unusual_weeks(grid, z_flag: float = Z_FLAG, min_share: float = 0.10):
    """Weeks flagged by at least `min_share` of departments, with direction and calendar label."""
    import pandas as pd

    z = robust_z(grid)
    flags = z.abs() >= z_flag
    rows = []
    for week in grid.columns:
        share = float(flags[week].mean())
        if share >= min_share:
            up = int((z[week] >= z_flag).sum())
            down = int((z[week] <= -z_flag).sum())
            rows.append({"week": week, "departments_flagged": int(flags[week].sum()), "share": round(share, 3),
                         "up": up, "down": down, "total_units": float(grid[week].sum()),
                         "label": calendar_label(week)})
    return pd.DataFrame(rows), flags
