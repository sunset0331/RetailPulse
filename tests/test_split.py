"""The shared time split: the dates on the full data, and no window learns from what it scores."""

from datetime import date, timedelta

from retailpulse import split

LAST = date(2020, 9, 22)   # the last day in H&M's transactions, a Tuesday


def test_dates_on_the_full_data():
    rec, clf = split.recommender_windows(LAST), split.classifier_windows(LAST)
    assert (rec["final"].start, rec["final"].end) == (date(2020, 9, 16), LAST)
    assert (rec["tune"].start, rec["tune"].end) == (date(2020, 9, 9), date(2020, 9, 15))
    assert (clf["test"].history_end, clf["test"].end) == (date(2020, 8, 26), LAST)
    assert (clf["train"].history_end, clf["train"].end) == (date(2020, 7, 29), date(2020, 8, 25))
    for w in split.all_windows(LAST).values():
        assert w.start.weekday() == 2, w.name   # every window starts on a Wednesday (retail week)


def test_windows_never_learn_from_what_they_score():
    for last in (LAST, date(2019, 1, 1), date(2020, 2, 29)):
        rec, clf = split.recommender_windows(last), split.classifier_windows(last)
        for w in split.all_windows(last).values():
            assert w.history_end <= w.start <= w.end <= last
        assert rec["tune"].end < rec["final"].start and rec["final"].days == rec["tune"].days == 7
        assert clf["train"].end == clf["test"].history_end - timedelta(days=1)   # train labels end before test features
        assert clf["train"].days == clf["test"].days == split.HORIZON


def test_history_and_scored_filter_on_the_dates(spark):
    days = [date(2020, 9, 14), date(2020, 9, 15), date(2020, 9, 16), date(2020, 9, 22)]
    tx = spark.createDataFrame([(d, "c1") for d in days], ["purchase_date", "customer_id"])
    final = split.recommender_windows(split.last_day(tx))["final"]
    assert [r[0] for r in split.history(tx, final).orderBy("purchase_date").collect()] == days[:2]
    assert [r[0] for r in split.scored(tx, final).orderBy("purchase_date").collect()] == days[2:]
