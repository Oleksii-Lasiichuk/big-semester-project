"""Simple effect checks for research question 1, each compared with placebo dates.

Unit: one night (report day d = the night that ends on the morning of d), Air Force quality 'ok',
period EFFECT_START .. EFFECT_END (massive attacks of >= 300 weapons are common only from mid-2024).

1. Moon: massive-attack rate and mean launched by moon-illumination quarter of the same night.
   Statistic: rate in the brightest quarter minus rate in the darkest quarter.
2. Cloud cover: the same by quarter of the national mean night cloud cover (24 oblast centres, reanalysis).
   Statistic: cloudiest quarter minus clearest quarter.
   Placebo for 1-2: the moon / cloud series shifted by 14-90 days (moon: shifts near whole lunar months excluded),
   which keeps the season roughly fixed and breaks any real link with the date.
3. Diplomacy: mean launched over the 7 nights after an event minus the 7 nights before it, averaged over events
   (all, scheduled talks/summits/calls, pressure = ultimatums/sanctions). Placebo: the same number of random dates
   (at least 7 days from any real event), drawn 2,000 times.

p = share of placebo statistics at least as extreme (two-sided) as the observed one.
Output: gold.effect_checks (group-level table) and gold.effect_placebo (one row per check).
"""
import argparse
import sys
from pathlib import Path

_root = sys.argv[sys.argv.index("--root") + 1] if "--root" in sys.argv else str(Path(__file__).resolve().parents[1])
sys.path.insert(0, str(Path(_root) / "src"))
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from pipeline.gold import EXCLUDED_OBLASTS  # noqa: E402
from pipeline.io import get_spark, read, write  # noqa: E402

EFFECT_START, EFFECT_END = "2024-07-01", "2026-11-18"
DIP_START = "2023-01-01"  # diplomacy: before/after differences need no massive attacks, so a longer period is used
N_PLACEBO = 2000
LUNAR = 29.53
RNG = np.random.default_rng(42)


def nights(spark):
    nat = read(spark, "gold", "national_day").select("day", "launched", "af_quality", "moon_illumination", "moon_phase_day")
    w = (read(spark, "silver", "weather_night").where(~F.col("oblast_id").isin(EXCLUDED_OBLASTS))
         .groupBy(F.col("night").alias("day")).agg(F.avg("cloud_cover_mean").alias("cloud")))
    d = nat.join(w, "day", "left").toPandas()
    d["day"] = pd.to_datetime(d["day"])
    d = d.sort_values("day").set_index("day")
    return d


def quarter_stat(df, col):
    q = pd.qcut(df[col], 4, labels=False, duplicates="drop")
    g = df.groupby(q)["big"].mean()
    return g.iloc[-1] - g.iloc[0]


def shift_check(d, col, name, exclude_lunar=False):
    ok = d[(d.af_quality == "ok") & d.launched.notna()].loc[EFFECT_START:EFFECT_END].copy()
    ok["big"] = (ok.launched >= 300).astype(float)
    ok = ok[ok[col].notna()]
    q = pd.qcut(ok[col], 4, labels=["Q1 (lowest)", "Q2", "Q3", "Q4 (highest)"])
    groups = (ok.groupby(q, observed=True)
              .agg(n=("big", "size"), big_rate=("big", "mean"), mean_launched=("launched", "mean"),
                   lo=(col, "min"), hi=(col, "max")).reset_index().rename(columns={col: "grp"}))
    groups.insert(0, "check", name)
    obs = quarter_stat(ok, col)
    series = d[col]
    shifts = [s for s in range(14, 91)] + [-s for s in range(14, 91)]
    if exclude_lunar:
        shifts = [s for s in shifts if min(abs(s - LUNAR * k) for k in range(-4, 5)) > 4]
    cache = {}  # the statistic depends only on the shift, so compute it once per shift

    def shifted(s):
        if s not in cache:
            x = ok.copy()
            x[col] = series.shift(s).reindex(x.index)
            cache[s] = quarter_stat(x[x[col].notna()], col)
        return cache[s]

    stats = [shifted(int(RNG.choice(shifts))) for _ in range(N_PLACEBO)]
    return groups, placebo_row(name, "big-attack rate, top minus bottom quarter", obs, np.array(stats), len(ok))


def placebo_row(name, statistic, obs, stats, n, period=None):
    stats = stats[~np.isnan(stats)]
    p = float(np.mean(np.abs(stats - stats.mean()) >= abs(obs - stats.mean())))
    return {"check": name, "statistic": statistic, "observed": float(obs), "placebo_mean": float(stats.mean()),
            "placebo_p05": float(np.quantile(stats, 0.05)), "placebo_p95": float(np.quantile(stats, 0.95)),
            "p_value": p, "n": int(n), "n_placebo": len(stats), "period": period or f"{EFFECT_START}..{EFFECT_END}"}


def window_diff(launched, dates, k=7):
    out = []
    for e in dates:
        before = launched.loc[e - pd.Timedelta(days=k):e - pd.Timedelta(days=1)]
        after = launched.loc[e + pd.Timedelta(days=1):e + pd.Timedelta(days=k)]
        if before.notna().sum() >= 4 and after.notna().sum() >= 4:
            out.append(after.mean() - before.mean())
    return np.array(out)


def diplomacy_checks(spark, d):
    cal = read(spark, "silver", "diplomacy_calendar").toPandas()
    cal["date"] = pd.to_datetime(cal["date"])
    ok = d[(d.af_quality == "ok")]["launched"]
    # a night belongs to report day d = morning of d: the night after event day e is report day e+1
    launched = ok.loc[DIP_START:EFFECT_END]
    groups, rows = [], []
    sets = {"all events": cal,
            "talks, summits, calls": cal[cal.type.isin(["talks", "summit", "call", "visit"])],
            "pressure (ultimatums, sanctions)": cal[cal.type.isin(["ultimatum", "sanctions"])]}
    all_ev = set(cal.date)
    lo, hi = launched.index.min() + pd.Timedelta(days=7), launched.index.max() - pd.Timedelta(days=7)
    candidates = [x for x in launched.index if lo <= x <= hi and all(abs((x - e).days) > 7 for e in all_ev)]
    # before/after difference of every candidate date, computed once (NaN where a window has < 4 nights)
    cand_diff = np.array([(lambda v: v[0] if len(v) else np.nan)(window_diff(launched, [c])) for c in candidates])
    for name, ev in sets.items():
        ev = ev[(ev.date >= lo) & (ev.date <= hi)]
        diffs = window_diff(launched, ev.date)
        if len(diffs) == 0:
            continue
        obs = diffs.mean()
        stats = []
        for _ in range(N_PLACEBO):
            pick = RNG.choice(len(candidates), size=len(diffs), replace=False)
            x = cand_diff[pick]
            x = x[~np.isnan(x)]  # dates without enough nights drop out, as in window_diff
            stats.append(x.mean() if len(x) else np.nan)
        rows.append(placebo_row(f"diplomacy: {name}", "mean launched, 7 nights after minus 7 before", obs,
                                np.array(stats), len(diffs), f"{DIP_START}..{EFFECT_END}"))
        before = np.mean([launched.loc[e - pd.Timedelta(days=7):e - pd.Timedelta(days=1)].mean() for e in ev.date])
        after = np.mean([launched.loc[e + pd.Timedelta(days=1):e + pd.Timedelta(days=7)].mean() for e in ev.date])
        groups.append({"check": f"diplomacy: {name}", "grp": "7 nights before", "n": len(diffs), "big_rate": None,
                       "mean_launched": before, "lo": None, "hi": None})
        groups.append({"check": f"diplomacy: {name}", "grp": "7 nights after", "n": len(diffs), "big_rate": None,
                       "mean_launched": after, "lo": None, "hi": None})
    verified = bool(cal["verified"].all())
    return pd.DataFrame(groups), rows, verified


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root")
    ap.parse_args()
    import time
    t0 = time.time()
    spark = get_spark()
    d = nights(spark)
    print(f"[{time.time() - t0:5.0f}s] {len(d)} nights loaded", flush=True)
    g1, r1 = shift_check(d, "moon_illumination", "moon illumination", exclude_lunar=True)
    print(f"[{time.time() - t0:5.0f}s] moon", flush=True)
    g2, r2 = shift_check(d, "cloud", "night cloud cover")
    print(f"[{time.time() - t0:5.0f}s] cloud", flush=True)
    g3, r3, verified = diplomacy_checks(spark, d)
    print(f"[{time.time() - t0:5.0f}s] diplomacy", flush=True)
    groups = pd.concat([g1, g2, g3], ignore_index=True)
    groups["grp"] = groups["grp"].astype(str)
    for c in ["lo", "hi", "big_rate", "mean_launched"]:
        groups[c] = groups[c].astype(float)
    placebo = pd.DataFrame([r1, r2] + r3)
    placebo["calendar_verified"] = verified
    print(groups.to_string(index=False))
    print(placebo.to_string(index=False))
    write(spark.createDataFrame(groups), "gold", "effect_checks")
    write(spark.createDataFrame(placebo), "gold", "effect_placebo")


if __name__ == "__main__":
    main()
