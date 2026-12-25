import json
from pathlib import Path

import requests

OUT = Path(__file__).resolve().parent.parent / "data" / "elevation"

r = requests.get("https://skopje.pulse.eco/rest/sensor", timeout=30)
r.raise_for_status()

sensors = []
for s in r.json():
    try:
        lat, lon = [float(x) for x in s["position"].split(",")]
    except (KeyError, ValueError, AttributeError):
        continue
    if 41.85 <= lat <= 42.15 and 21.20 <= lon <= 21.70:
        sensors.append({"sensor_id": s["sensorId"], "lat": lat, "lon": lon})

for i in range(0, len(sensors), 100):
    batch = sensors[i:i + 100]
    r = requests.get("https://api.open-meteo.com/v1/elevation", params={
        "latitude": ",".join(str(s["lat"]) for s in batch),
        "longitude": ",".join(str(s["lon"]) for s in batch),
    }, timeout=30)
    r.raise_for_status()
    for s, metres in zip(batch, r.json()["elevation"]):
        s["elevation"] = metres

OUT.mkdir(parents=True, exist_ok=True)
(OUT / "sensors.json").write_text("\n".join(json.dumps(s) for s in sensors))
print(f"Saved {len(sensors)} sensors")