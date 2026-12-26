"""
The one time split every Phase 2 model uses, so no model sees the period it is scored on.

A window has three dates:
  history_end  features and training use purchases strictly before this day
  start, end   the purchases scored (or used as labels), both days included

Windows are counted back from the last day in the data, so the same code works on the
full data (last day Tuesday 22 September 2020) and on small test fixtures:

  recommender  final: the last 7 days (16 to 22 Sep 2020), scored once and never tuned on
               tune:  the 7 days before (9 to 15 Sep), for choosing settings
  classifier   test:  history before 26 Aug, label = bought in the last 28 days
               train: history before 29 Jul, label = bought in the 28 days before the test
                      window, so training labels end the day before test features begin

H&M's retail week runs Wednesday to Tuesday, like the competition's test week; on the full
data every window here starts on a Wednesday.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, timedelta
from typing import Dict

WEEK = 7
HORIZON = 28   # the classifier's "will they buy again" period, in days


@dataclass(frozen=True)
class Window:
    name: str
    history_end: date   # exclusive: history is purchase_date < history_end
    start: date         # inclusive
    end: date           # inclusive

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def as_dict(self) -> Dict[str, str]:
        d = {k: str(v) for k, v in asdict(self).items()}
        d["days"] = str(self.days)
        return d


def _window(name: str, start: date, end: date) -> Window:
    return Window(name, history_end=start, start=start, end=end)


def recommender_windows(last: date) -> Dict[str, Window]:
    final_start = last - timedelta(days=WEEK - 1)
    tune_end = final_start - timedelta(days=1)
    return {"tune": _window("recommender_tune", tune_end - timedelta(days=WEEK - 1), tune_end),
            "final": _window("recommender_final", final_start, last)}


def classifier_windows(last: date, horizon: int = HORIZON) -> Dict[str, Window]:
    test_start = last - timedelta(days=horizon - 1)
    train_end = test_start - timedelta(days=1)
    return {"train": _window("classifier_train", train_end - timedelta(days=horizon - 1), train_end),
            "test": _window("classifier_test", test_start, last)}


def all_windows(last: date) -> Dict[str, Window]:
    out = {}
    for group in (recommender_windows(last), classifier_windows(last)):
        out.update({w.name: w for w in group.values()})
    return out


def last_day(tx) -> date:
    from pyspark.sql import functions as F

    return tx.agg(F.max("purchase_date")).first()[0]


def history(tx, window: Window):
    """Purchases a model may learn from: strictly before the window."""
    from pyspark.sql import functions as F

    return tx.where(F.col("purchase_date") < F.lit(window.history_end))


def scored(tx, window: Window):
    """Purchases inside the window: what is predicted, never learned from."""
    from pyspark.sql import functions as F

    return tx.where(F.col("purchase_date").between(F.lit(window.start), F.lit(window.end)))
