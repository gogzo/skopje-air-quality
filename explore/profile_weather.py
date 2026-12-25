import requests
import pandas as pd

r = requests.get("https://api.open-meteo.com/v1/forecast", params={
    "latitude": 42.0,
    "longitude": 21.43,
    "hourly": "temperature_2m,wind_speed_10m,precipitation",
    "past_days": 7,
    "forecast_days": 1,
    "timezone": "UTC",
}, timeout=30)
r.raise_for_status()

data = r.json()
print(data["hourly_units"])

df = pd.DataFrame(data["hourly"])
df["day"] = df["time"].str[:10]
print(df.head())
print(df.groupby("day").agg(
    temp_mean=("temperature_2m", "mean"),
    wind_mean=("wind_speed_10m", "mean"),
    wind_max=("wind_speed_10m", "max"),
    rain_total=("precipitation", "sum"),
).round(2))