"""Download the 90 days once from both sources, save them compressed, and record their checksums.

One Energy-Charts request and six Met Éireann files. The pipeline and CI read these saved copies.
"""
from __future__ import annotations

import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import sys
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from irish_grid_pipeline.config import (  # noqa: E402
    DATA_LICENCE,
    ENERGY_CHARTS_URL,
    FIRST_DAY,
    LAST_DAY,
    MET_EIREANN_URL,
    STATIONS,
)
from irish_grid_pipeline.extract import (  # noqa: E402
    GRID_FILE,
    MANIFEST_FILE,
    WEATHER_FILE,
    http_get_text,
    parse_station_file,
)
from irish_grid_pipeline.warehouse import utc_now  # noqa: E402


def save(path: Path, data: bytes) -> dict[str, object]:
    """Compress without a timestamp, so the same data always gives the same checksum."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(data, mtime=0))
    saved = path.read_bytes()
    return {
        "file": path.relative_to(ROOT).as_posix(),
        "bytes_gz": len(saved),
        "sha256": hashlib.sha256(saved).hexdigest(),
    }


def main() -> None:
    first, last = dt.date.fromisoformat(FIRST_DAY), dt.date.fromisoformat(LAST_DAY)
    query = urllib.parse.urlencode({"country": "ie", "start": f"{FIRST_DAY}T00:00Z", "end": f"{LAST_DAY}T23:59Z"})
    grid = json.loads(http_get_text(f"{ENERGY_CHARTS_URL}?{query}", timeout=35))

    weather = []
    for station in STATIONS:
        text = http_get_text(f"{MET_EIREANN_URL}/dly{station.station_id}.csv", timeout=35)
        weather += parse_station_file(text, station, start=first, end=last)
    weather.sort(key=lambda r: (r["obs_date"], r["station_id"]))
    table = io.StringIO()
    writer = csv.DictWriter(table, fieldnames=list(weather[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(weather)

    manifest = {
        "captured_at_utc": utc_now(),
        "licence": DATA_LICENCE,
        "window_start_utc": FIRST_DAY,
        "window_end_utc": LAST_DAY,
        "window_days": (last - first).days + 1,
        "archives": {
            "entsoe_ie_grid": {
                "source_endpoint": ENERGY_CHARTS_URL,
                "country": "ie",
                "half_hour_intervals": len(grid["unix_seconds"]),
                **save(GRID_FILE, (json.dumps(grid, separators=(",", ":"), sort_keys=True) + "\n").encode()),
            },
            "met_eireann_weather": {
                "source_endpoint": MET_EIREANN_URL,
                "stations": [{"station_id": s.station_id, "station_name": s.name, "coastal_zone": s.zone} for s in STATIONS],
                "station_day_rows": len(weather),
                **save(WEATHER_FILE, table.getvalue().encode()),
            },
        },
    }
    MANIFEST_FILE.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
