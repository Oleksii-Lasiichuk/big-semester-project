"""Streaming producer: lands JSON files in the Unity Catalog volume that stream_score.py reads with Auto Loader.

Replay mode (main demo): walks simulated time hour by hour from --from and writes, per hour,
  alerts/alerts_<YYYYmmddHH>.json  the part of every alert that falls inside that UTC hour (causal: an alert's end
                                    is never known before it happens); orig_started_at ties the pieces together
  weather/weather_<YYYYmmdd>.json   at 17:00 Kyiv: hourly weather for the coming night (reanalysis = perfect forecast)
  af/af_<YYYYmmdd>.json             at 09:00 Kyiv: the Air Force count of the night that just ended
Live mode (bonus): every --every minutes writes the latest Vadimkin CSV alerts (last 3 days), the Open-Meteo
forecast for the 24 oblast centres and the latest Air Force morning summary (t.me/s/kpszsu). No alerts.in.ua.

Usage:
  python scripts/stream_producer.py --mode replay --from 2026-11-20 --to 2026-11-23 --speed 60
  python scripts/stream_producer.py --mode live --once
  --dest /Volumes/workspace/airwar_bronze/stream (default; uploaded with the Databricks SDK when run locally)
  --dest local:/tmp/stream (plain folder, for tests)
"""
import argparse
import io
import os
import json
import sys
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))
from pipeline.reference import OBLASTS  # noqa: E402

KYIV = ZoneInfo("Europe/Kyiv")
VADIMKIN = "https://raw.githubusercontent.com/Vadimkin/ukrainian-air-raid-sirens-dataset/main/datasets/official_data_en.csv"
WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "snowfall", "cloud_cover", "cloud_cover_low",
                "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m"]
PROFILE = "OWN"


class Sink:
    def __init__(self, dest, profile=PROFILE):
        # on Databricks the volume is a local path; elsewhere upload through the Files API (macOS also has /Volumes)
        self.local = dest.startswith("local:") or "DATABRICKS_RUNTIME_VERSION" in os.environ
        self.root = dest[len("local:"):] if dest.startswith("local:") else dest
        if not self.local:
            from databricks.sdk import WorkspaceClient
            self.w = WorkspaceClient(profile=profile)

    def put(self, rel, rows):
        data = "\n".join(json.dumps(r, ensure_ascii=False, default=str) for r in rows).encode()
        path = f"{self.root}/{rel}"
        if self.local:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            tmp = Path(path + ".tmp")
            tmp.write_bytes(data)
            tmp.rename(path)  # Auto Loader must not see half-written files
        else:
            self.w.files.upload(path, io.BytesIO(data), overwrite=True)
        return path


# ------------------------------------------------------------------ sources
def load_alerts(path=None):
    import pandas as pd
    src = path or VADIMKIN
    d = pd.read_csv(src, low_memory=False, dtype={"alert_level": "string", "alert_level_source": "string"})
    d["s"] = pd.to_datetime(d["started_at"], utc=True)
    d["f"] = pd.to_datetime(d["finished_at"], utc=True)
    return d


def alert_pieces(d, h0, h1):
    """Parts of alerts overlapping [h0, h1)."""
    x = d[(d.s < h1) & (d.f > h0)]
    out = []
    for r in x.itertuples():
        out.append({"oblast": r.oblast, "raion": None if r.raion != r.raion else r.raion,
                    "hromada": None if r.hromada != r.hromada else r.hromada, "level": r.level,
                    "alert_level": None if r.alert_level is None or r.alert_level != r.alert_level else str(r.alert_level),
                    "orig_started_at": r.s.isoformat(), "started_at": max(r.s, h0).isoformat(),
                    "finished_at": min(r.f, h1).isoformat()})
    return out


def weather_archive_rows(night_start_utc, hours=14):
    """Hourly reanalysis rows for every oblast centre for the night that starts at night_start_utc."""
    rows = []
    for oid, *_ in OBLASTS:
        p = ROOT / "data" / "raw" / "weather" / f"{oid}.json"
        if not p.exists():
            continue
        h = json.loads(p.read_text())["hourly"]
        idx = {t: i for i, t in enumerate(h["time"])}
        for k in range(hours):
            t = (night_start_utc + timedelta(hours=k)).strftime("%Y-%m-%dT%H:%M")
            if t in idx:
                rows.append({"oblast_id": oid, "time_utc": t, "source": "archive",
                             **{v: h[v][idx[t]] for v in WEATHER_VARS}})
    return rows


def weather_forecast_rows():
    """Open-Meteo forecast (no key), same variables as the archive, times in UTC."""
    rows = []
    for oid, _, _, _, lat, lon, *_ in OBLASTS:
        url = (f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&hourly={','.join(WEATHER_VARS)}"
               f"&timezone=UTC&past_days=1&forecast_days=2")
        with urllib.request.urlopen(url, timeout=60) as r:
            h = json.load(r)["hourly"]
        for i, t in enumerate(h["time"]):
            rows.append({"oblast_id": oid, "time_utc": t, "source": "forecast", **{v: h[v][i] for v in WEATHER_VARS}})
        time.sleep(0.3)
    return rows


def af_replay_rows(night):
    import pandas as pd
    p = ROOT / "data" / "lake" / "silver" / "af_nightly"
    d = pd.read_parquet(p, columns=["night", "launched", "shot_down", "hit_locations", "quality"])
    d = d[pd.to_datetime(d.night).dt.date == night]
    return [{"night": str(night), "launched": _num(r.launched), "shot_down": _num(r.shot_down),
             "hit_locations": _num(r.hit_locations), "quality": r.quality, "source": "replay"} for r in d.itertuples()]


def af_live_rows():
    """Air Force morning summaries from the first pages of t.me/s/kpszsu, parsed with the same regex as the pipeline."""
    import tg_export
    from llm_extract_batch import parse_af_summary
    rows, before = [], None
    stop = datetime.now(timezone.utc) - timedelta(hours=36)  # the channel posts ~300 times a day
    for _ in range(60):
        posts = list(tg_export.parse(tg_export.fetch("kpszsu", before)))
        if not posts:
            break
        for p in posts:
            x = parse_af_summary(p["text"], datetime.fromisoformat(p["datetime"]))
            if x and x["night_of"]:
                launched = x["launched_total"] or ((x["launched_drones"] or 0) + (x["launched_missiles"] or 0)) or None
                rows.append({"night": x["night_of"], "launched": launched, "shot_down": x["shot_down_total"],
                             "hit_locations": x["hit_locations"], "quality": "ok", "source": p["url"]})
        if min(datetime.fromisoformat(p["datetime"]) for p in posts if p["datetime"]) < stop:
            break
        before = min(p["post_id"] for p in posts)
        time.sleep(1.5)
    best = {}
    for r in rows:  # one row per night: the largest reported total
        if r["night"] not in best or (r["launched"] or 0) > (best[r["night"]]["launched"] or 0):
            best[r["night"]] = r
    return list(best.values())


def _num(v):
    return None if v is None or v != v else float(v)


# ------------------------------------------------------------------ modes
def replay(a, sink):
    d = load_alerts(a.csv)
    t = datetime.fromisoformat(a.start).replace(tzinfo=KYIV).astimezone(timezone.utc)
    end = datetime.fromisoformat(a.to).replace(tzinfo=KYIV).astimezone(timezone.utc) if a.to else None
    step = 60.0 / a.speed if a.speed > 0 else 0
    n = 0
    while end is None or t < end:
        h1 = t + timedelta(hours=1)
        rows = alert_pieces(d, t, h1)
        sink.put(f"alerts/alerts_{t:%Y%m%d%H}.json", rows or [{"heartbeat": True, "finished_at": h1.isoformat()}])
        local = h1.astimezone(KYIV)
        if local.hour == 17:  # forecast for the night 18:00 -> 07:00
            ns = local.replace(hour=18, minute=0).astimezone(timezone.utc)
            sink.put(f"weather/weather_{local:%Y%m%d}.json", weather_archive_rows(ns))
        if local.hour == 9:
            r = af_replay_rows(local.date())
            if r:
                sink.put(f"af/af_{local:%Y%m%d}.json", r)
        n += 1
        print(f"{h1.astimezone(KYIV):%Y-%m-%d %H:%M} Kyiv: {len(rows)} alert pieces", flush=True)
        t = h1
        if a.hours and n >= a.hours:
            break
        time.sleep(step)


def live(a, sink):
    while True:
        now = datetime.now(timezone.utc)
        d = load_alerts(a.csv)
        recent = d[d.f >= now - timedelta(days=3)]
        rows = [{"oblast": r.oblast, "raion": None if r.raion != r.raion else r.raion,
                 "hromada": None if r.hromada != r.hromada else r.hromada, "level": r.level,
                 "alert_level": None if r.alert_level is None or r.alert_level != r.alert_level else str(r.alert_level),
                 "orig_started_at": r.s.isoformat(), "started_at": r.s.isoformat(), "finished_at": r.f.isoformat()}
                for r in recent.itertuples()]
        print(f"alerts: {len(rows)} in the last 3 days, last start {d.s.max()}", flush=True)
        sink.put(f"alerts/live_{now:%Y%m%d%H%M}.json", rows)
        w = weather_forecast_rows()
        print(f"weather forecast: {len(w)} hourly rows", flush=True)
        sink.put(f"weather/live_{now:%Y%m%d%H%M}.json", w)
        af = af_live_rows()
        print(f"air force: {[(r['night'], r['launched']) for r in af]}", flush=True)
        if af:
            sink.put(f"af/live_{now:%Y%m%d%H%M}.json", af)
        if a.once:
            break
        time.sleep(a.every * 60)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["replay", "live"], default="replay")
    ap.add_argument("--from", dest="start", default="2026-11-20T00:00", help="replay start, Kyiv time")
    ap.add_argument("--to", help="replay end, Kyiv time")
    ap.add_argument("--hours", type=int, help="stop after this many simulated hours")
    ap.add_argument("--speed", type=float, default=60, help="simulated minutes per real second (60 = 1 h/s, 0 = no wait)")
    ap.add_argument("--every", type=float, default=15, help="live: minutes between polls")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--csv", help="alerts CSV (default: data/raw/alerts in replay, the Vadimkin URL in live)")
    ap.add_argument("--dest", default="/Volumes/workspace/airwar_bronze/stream")
    ap.add_argument("--profile", default=PROFILE)
    a = ap.parse_args()
    if a.mode == "replay" and not a.csv:
        a.csv = str(ROOT / "data" / "raw" / "alerts" / "official_data_en.csv")
    sink = Sink(a.dest, a.profile)
    (replay if a.mode == "replay" else live)(a, sink)


if __name__ == "__main__":
    main()
