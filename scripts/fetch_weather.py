"""Download hourly historical weather (Open-Meteo archive, ERA5) for every oblast centre.

Output: data/raw/weather/<oblast_id>.json (raw API response, times in UTC).
Usage: python scripts/fetch_weather.py --start 2022-02-20 --end 2026-11-15
       python scripts/fetch_weather.py --end 2026-12-07 --append   # extend existing files (re-fetches the last 3 days)
"""
import argparse
import json
import sys
import time
import urllib.request
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pipeline.reference import OBLASTS  # noqa: E402

VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "snowfall", "cloud_cover", "cloud_cover_low",
        "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m"]
OUT = Path(__file__).resolve().parents[1] / "data" / "raw" / "weather"


def get(url):
    for attempt in range(6):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                return json.load(r)
        except Exception as e:
            print(f"{e!r}, retrying", file=sys.stderr)
            time.sleep(60 * (attempt + 1))
    raise SystemExit(f"failed: {url}")


def merge(old, new):
    """Replace old hours from the first new hour onwards; hours with all-null values in new are dropped."""
    first = new["hourly"]["time"][0]
    keep = [i for i, t in enumerate(old["hourly"]["time"]) if t < first]
    valid = [i for i in range(len(new["hourly"]["time"])) if any(new["hourly"][v][i] is not None for v in VARS)]
    for k in ["time"] + VARS:
        old["hourly"][k] = [old["hourly"][k][i] for i in keep] + [new["hourly"][k][i] for i in valid]
    return old


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2022-02-20")
    ap.add_argument("--end", required=True)
    ap.add_argument("--append", action="store_true")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    for oid, name, _, centre, lat, lon, *_ in OBLASTS:
        path = OUT / f"{oid}.json"
        old = json.loads(path.read_text()) if path.exists() else None
        if old and not a.append:
            continue
        start = a.start
        if old:
            start = (date.fromisoformat(old["hourly"]["time"][-1][:10]) - timedelta(days=3)).isoformat()
        url = (f"https://archive-api.open-meteo.com/v1/archive?latitude={lat}&longitude={lon}"
               f"&start_date={start}&end_date={a.end}&hourly={','.join(VARS)}&timezone=UTC")
        data = get(url)
        if old:
            data = merge(old, data)
        data["oblast_id"], data["centre"] = oid, centre
        path.write_text(json.dumps(data))
        print(f"{oid} {centre}: {len(data['hourly']['time'])} hours, last {data['hourly']['time'][-1]}")
        time.sleep(3)


if __name__ == "__main__":
    main()
