import requests, pandas as pd

BASE = "https://skopje.pulse.eco/rest"
DAY = {"from": "2026-12-18T00:00:00+01:00", "to": "2026-12-19T00:00:00+01:00"}
TYPES = ["pm10", "pm25", "no2", "o3", "temperature", "humidity", "pressure", "noise_dba"]

sensors = pd.DataFrame(requests.get(f"{BASE}/sensor").json())

frames = []
for t in TYPES:
    r = requests.get(f"{BASE}/dataRaw", params={**DAY, "type": t})
    print(t, r.status_code, len(r.json()) if r.ok else r.text[:100])
    if r.ok and r.json():
        frames.append(pd.DataFrame(r.json()))
df = pd.concat(frames)

df["value_num"] = pd.to_numeric(df["value"], errors="coerce")   # non-numbers become NaN
df["ts"] = pd.to_datetime(df["stamp"], utc=True)

print("\n--- sensor status ---\n", sensors["status"].value_counts())
print("\n--- readings per type ---\n", df["type"].value_counts())
print("\n--- values per type ---\n", df.groupby("type")["value_num"].describe())
print("\nnon-numeric values:", df["value_num"].isna().sum())
print("exact duplicates:", df.duplicated(["sensorId", "type", "stamp"]).sum())

active = df["sensorId"].nunique()
orphans = set(df["sensorId"]) - set(sensors["sensorId"])
print(f"\nsensors reporting: {active}, not in sensor list: {len(orphans)}")

gaps = df[df["type"] == "pm10"].sort_values("ts").groupby("sensorId")["ts"].diff().dt.total_seconds() / 60
print("\nminutes between pm10 readings:\n", gaps.describe())