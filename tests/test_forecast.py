"""Weekly forecast and unusual weeks: retail weeks, the grid, baselines, metrics, robust z and the calendar."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from retailpulse import forecast as fc


def test_retail_weeks_start_on_wednesday():
    assert fc.week_start(date(2019, 11, 29)) == date(2019, 11, 27)      # Black Friday 2019 was a Friday
    assert fc.week_start(date(2020, 9, 22)) == date(2020, 9, 16)        # the data's last day, a Tuesday
    assert fc.week_start(date(2020, 9, 16)) == date(2020, 9, 16)


def test_grid_drops_the_partial_first_week_fills_gaps_and_sparse_departments():
    first = date(2018, 9, 20)                                            # a Thursday: its week is partial
    weeks = [fc.week_start(first) + timedelta(weeks=i) for i in range(11)]
    rows = [(1, "Jersey", w, 10.0, 1.0) for w in weeks]                  # sells every week
    rows += [(2, "Rare", w, 5.0, 1.0) for w in weeks[:3]]                # sells in 3 of 11 weeks
    rows = [r for r in rows if not (r[0] == 1 and r[2] == weeks[5])]     # one missing week for dept 1
    series = pd.DataFrame(rows, columns=["department_no", "department_name", "week", "units", "revenue"])
    grid, names = fc.complete(series, first)
    assert list(grid.index) == [1] and names.tolist() == ["Jersey"]
    assert grid.columns[0] == weeks[1] and grid.shape[1] == 10           # the partial week is gone
    assert grid.loc[1, weeks[5]] == 0.0 and (grid > 0).mean(axis=1).iloc[0] == pytest.approx(0.9)


def _seasonal(departments=20, weeks=110, seed=0):
    rng = np.random.default_rng(seed)
    cols = [date(2018, 9, 26) + timedelta(weeks=i) for i in range(weeks)]
    t = np.arange(weeks)
    data = {d: (100 + 40 * d % 7) * (1 + 0.5 * np.sin(2 * np.pi * t / 52)) * rng.lognormal(0, 0.05, weeks)
            for d in range(departments)}
    return pd.DataFrame(data, index=cols).T


def test_baselines_use_the_last_and_the_year_ago_week():
    grid = _seasonal(departments=3)
    p = fc.backtest(grid, origins=2, horizons=(1, 2))
    n = grid.shape[1]
    row = p[(p.model == "naive") & (p.horizon == 2) & (p.department_no == 0)].iloc[0]
    t = list(grid.columns).index(row.origin)
    assert row.predicted == pytest.approx(grid.iat[0, t]) and row.actual == pytest.approx(grid.iat[0, t + 2])
    sn = p[(p.model == "seasonal_naive") & (p.horizon == 2) & (p.department_no == 0)].iloc[0]
    assert sn.predicted == pytest.approx(grid.iat[0, t + 2 - fc.SEASON])
    assert p.target_week.max() == grid.columns[n - 1]                    # never past the data


def test_wape_and_mase_match_a_hand_count():
    p = pd.DataFrame({"model": "m", "horizon": 1, "department_no": [1, 1, 2],
                      "actual": [10.0, 20.0, 30.0], "predicted": [12.0, 18.0, 27.0], "scale": [2.0, 2.0, 3.0]})
    s = fc.scores(p).iloc[0]
    assert s.wape == pytest.approx(7 / 60, abs=1e-4)                     # (2 + 2 + 3) / (10 + 20 + 30)
    assert s.mase == pytest.approx((1.0 + 1.0) / 2, abs=1e-4)           # dept 1: mean(2/2, 2/2); dept 2: 3/3


def test_gradient_boosting_learns_the_season_better_than_naive():
    out = fc.scores(fc.backtest(_seasonal(), origins=6, horizons=(4,)))
    by = out.set_index("model").wape
    assert by["gradient_boosting"] < by["naive"]


def test_a_shared_spike_is_flagged_and_labelled_a_lone_one_is_not_company_wide():
    grid = _seasonal(departments=20, weeks=80, seed=1)
    bf = fc.week_start(date(2019, 11, 29))
    grid[bf] = grid[bf] * 4                                              # every department at once
    lone = grid.columns[30]
    grid.loc[3, lone] = grid.loc[3, lone] * 6                            # one department only
    weeks, flags = fc.unusual_weeks(grid)
    assert list(weeks.week) == [bf] and weeks.iloc[0].label == "Black Friday" and weeks.iloc[0].up == 20
    assert flags.loc[3, lone]                                            # flagged for its department
    assert fc.calendar_label(date(2020, 4, 1)).startswith("store closures")
    assert fc.calendar_label(date(2020, 7, 1)) == "unexplained"
