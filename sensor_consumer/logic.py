"""Sensor lane logic: 5-minute windows per fridge sensor, and the 2 to 8 degrees C rule."""
from datetime import datetime

WINDOW_S = 300            # 5-minute windows
LOW_C, HIGH_C = 2.0, 8.0  # vaccines must be kept between 2 and 8 degrees C


def window_start(ts: str) -> datetime:
    t = datetime.fromisoformat(ts)
    return datetime.fromtimestamp(int(t.timestamp()) // WINDOW_S * WINDOW_S, tz=t.tzinfo)


def out_of_range(temp_c: float) -> bool:
    return temp_c < LOW_C or temp_c > HIGH_C


def summarise(readings):
    """Group a batch of readings into (sensor, window) summaries: min, max, avg, count, breach."""
    groups = {}
    for r in readings:
        key = (r["sensor_id"], window_start(r["ts"]))
        g = groups.setdefault(key, {"facility_id": r["facility_id"], "temps": []})
        g["temps"].append(float(r["temp_c"]))
    out = []
    for (sensor, win), g in groups.items():
        t = g["temps"]
        out.append({"sensor_id": sensor, "window_start": win, "facility_id": g["facility_id"],
                    "min_c": min(t), "max_c": max(t), "avg_c": round(sum(t) / len(t), 1),
                    "n": len(t), "breach": any(out_of_range(x) for x in t)})
    return out
