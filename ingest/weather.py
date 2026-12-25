import json
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

OUT = Path(__file__).resolve().parent.parent / "data" / "weather"

r = requests.get("https://api.open-meteo.com/v1/forecast", params={
    "latitude": 42.0,
    "longitude": 21.43,
    "hourly": "temperature_2m,wind_speed_10m,precipitation",
    "past_days": 14,
    "forecast_days": 1,
    "timezone": "UTC",
}, timeout=30)
r.raise_for_status()
h = r.json()["hourly"]

today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
days = {}
for time, temp, wind, rain in zip(h["time"], h["temperature_2m"], h["wind_speed_10m"], h["precipitation"]):
    day = time[:10]
    if day >= today:
        continue
    days.setdefault(day, []).append(
        {"time": time, "temperature": temp, "wind_speed": wind, "precipitation": rain}
    )

OUT.mkdir(parents=True, exist_ok=True)
for day, records in days.items():
    path = OUT / f"{day}.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"day": day, "records": records}))
    os.replace(tmp, path)

print(f"Saved {len(days)} days to {OUT}")