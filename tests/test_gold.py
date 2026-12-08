import sys
from datetime import date, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pipeline import features as FS  # noqa: E402
from pipeline import gold  # noqa: E402
from pipeline.io import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = get_spark()
    s.sparkContext.setLogLevel("ERROR")
    return s


def test_session_timezone_is_utc(spark):
    # Kyiv wall-clock hours come from from_utc_timestamp, which is only correct with a UTC session time zone
    assert spark.conf.get("spark.sql.session.timeZone") in ("UTC", "Etc/UTC")


def test_warning_windows_in_kyiv_time(spark):
    W, N = "масована атака, будьте обережні", "звичайна новина"
    rows = [  # (channel, posted_utc, text) -> Kyiv time in the comment
        ("ssternenko", "2025-07-18 08:59:00", W),  # 11:59 summer (UTC+3): before the window
        ("ssternenko", "2025-07-18 09:00:00", W),  # 12:00: in 12-18
        ("lachentyt", "2025-07-18 14:59:00", W),   # 17:59: in 12-18
        ("lachentyt", "2025-07-18 15:00:00", W),   # 18:00: in 18-24
        ("lachentyt", "2025-07-18 12:00:00", N),   # 15:00: counted as a post, not a warning
        ("kpszsu", "2025-07-18 12:00:00", W),      # other channel: ignored
        ("ssternenko", "2025-01-18 09:30:00", W),  # 11:30 winter (UTC+2): before the window
        ("ssternenko", "2025-01-18 10:00:00", W),  # 12:00 winter: in 12-18
        ("ssternenko", "2025-01-18 21:59:00", W),  # 23:59: in 18-24 of Jan 18
        ("ssternenko", "2025-01-18 22:00:00", W),  # 00:00 Jan 19: no window
        ("ssternenko", "2025-03-30 09:00:00", W),  # DST day (switch at 01:00 UTC): 12:00 Kyiv, in 12-18
        ("ssternenko", "2025-03-29 09:59:00", W),  # day before DST: 11:59 Kyiv, before the window
    ]
    df = spark.createDataFrame([(c, datetime.fromisoformat(t + "+00:00"), x) for c, t, x in rows],  # explicit UTC
                               "channel string, posted_utc timestamp, text string")
    got = {r.day: r for r in gold.tg_warnings(df).collect()}
    s = got[date(2025, 7, 18)]
    assert (s.tgw_warn_posts, s.tgw_all_posts, s.tgw24_warn_posts) == (2, 3, 1)
    w = got[date(2025, 1, 18)]
    assert (w.tgw_warn_posts, w.tgw24_warn_posts) == (1, 1)
    assert got[date(2025, 1, 19)].tgw_warn_posts + got[date(2025, 1, 19)].tgw24_warn_posts == 0
    assert got[date(2025, 3, 30)].tgw_warn_posts == 1
    assert got[date(2025, 3, 29)].tgw_warn_posts == 0


def test_feature_sets_nested_and_lag_only():
    cols = ["launched", "launched_lag1", "civ_killed", "civ_killed_lag1", "diplomacy_posts", "diplomacy_posts_mean7",
            "nn_moon_illumination", "moon_illumination", "tgw_warn_flag", "tgw24_warn_flag", "now24_x", "y_next_launched"]
    a, b = FS.feature_columns(cols, "national", "A"), FS.feature_columns(cols, "national", "B")
    c, d = FS.feature_columns(cols, "national", "C"), FS.feature_columns(cols, "national", "D")
    assert a == ["nn_moon_illumination"]
    assert set(a) < set(b) < set(c) < set(d)
    assert "civ_killed" not in c and "diplomacy_posts" not in d   # same-day event values are never features
    assert "tgw_warn_flag" not in d and "tgw_warn_flag" in FS.feature_columns(cols, "national", "D+")
    assert "tgw24_warn_flag" not in FS.feature_columns(cols, "national", "D+")
    assert "y_next_launched" not in FS.feature_columns(cols, "national", "D+24")
