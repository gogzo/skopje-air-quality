import json
from datetime import datetime, timezone
from pathlib import Path

import requests

OUT = Path(__file__).resolve().parent.parent / "data" / "sensors"

r = requests.get("https://skopje.pulse.eco/rest/sensor", timeout=30)
r.raise_for_status()

today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
rows = [{**sensor, "snapshot_date": today} for sensor in r.json()]

OUT.mkdir(parents=True, exist_ok=True)
(OUT / f"{today}.json").write_text("\n".join(json.dumps(row) for row in rows))
print(f"Saved {len(rows)} sensors for {today}")