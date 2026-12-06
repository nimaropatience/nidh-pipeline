"""Sensor consumer: sensor.readings -> sensor_reading_agg + fridge alerts (the orange lane).

It runs in its OWN consumer group, reads its OWN topic and has its OWN container,
so a flood of sensor readings can never slow down vaccination records (sensor isolation).

Loop:
  1. read up to 500 readings
  2. summarise them per sensor per 5-minute window and UPSERT the summary
     (min/max are merged, the average is a weighted average, the count is added)
  3. if a reading is outside 2 to 8 degrees C, send ONE alert per sensor per window to the mock SMS log
  4. commit offsets after the database write
"""
import json
import os
import signal
import time

import psycopg
from confluent_kafka import Consumer
from prometheus_client import Counter, start_http_server

from sensor_consumer.logic import summarise
from sms_mock import gateway

BROKERS = os.getenv("BROKERS", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
DB_URL = os.getenv("DB_URL", "postgresql://nidh_app@crdb-1:26257,crdb-2:26257,crdb-3:26257/nidh?sslmode=disable")

READINGS = Counter("nidh_sensor_readings_total", "Sensor readings processed")
ALERTS = Counter("nidh_fridge_alerts_total", "Fridge temperature alerts sent")
BAD = Counter("nidh_sensor_bad_messages_total", "Sensor messages that could not be read")

UPSERT_SQL = """
INSERT INTO sensor_reading_agg (sensor_id, window_start, facility_id, min_c, max_c, avg_c, n_readings, breach)
VALUES (%(sensor_id)s, %(window_start)s, %(facility_id)s, %(min_c)s, %(max_c)s, %(avg_c)s, %(n)s, %(breach)s)
ON CONFLICT (sensor_id, window_start) DO UPDATE SET
  min_c = least(sensor_reading_agg.min_c, excluded.min_c),
  max_c = greatest(sensor_reading_agg.max_c, excluded.max_c),
  avg_c = round((sensor_reading_agg.avg_c * sensor_reading_agg.n_readings + excluded.avg_c * excluded.n_readings)
                / (sensor_reading_agg.n_readings + excluded.n_readings), 1),
  n_readings = sensor_reading_agg.n_readings + excluded.n_readings,
  breach = sensor_reading_agg.breach OR excluded.breach
"""


def connect_db():
    while True:
        try:
            return psycopg.connect(DB_URL, autocommit=True)
        except Exception as e:
            print("waiting for database:", e)
            time.sleep(3)


def main():
    start_http_server(9100)
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "sensor-consumer",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "session.timeout.ms": 10000})
    consumer.subscribe(["sensor.readings"])
    conn = connect_db()
    alerted = set()                          # (sensor, window) pairs already alerted
    stopping = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stopping.update(now=True))
    print("sensor consumer started")

    while not stopping["now"]:
        msgs = [m for m in consumer.consume(num_messages=500, timeout=1.0) if m.error() is None]
        if not msgs:
            continue
        readings = []
        for m in msgs:
            try:
                r = json.loads(m.value())
                float(r["temp_c"]), r["sensor_id"], r["facility_id"], r["ts"]
                readings.append(r)
            except Exception:
                BAD.inc()                    # a broken sensor message is just counted and skipped
        summaries = summarise(readings)

        while True:
            try:
                with conn.transaction():
                    for s in summaries:
                        conn.execute(UPSERT_SQL, s)
                break
            except Exception as e:
                print("database error, retrying:", e)
                time.sleep(2)
                conn = connect_db()
        consumer.commit(asynchronous=False)

        for s in summaries:
            key = (s["sensor_id"], s["window_start"])
            if s["breach"] and key not in alerted:
                alerted.add(key)
                ALERTS.inc()
                gateway.send(to="SYN-FACILITY-" + s["facility_id"],
                             text=f"FRIDGE ALERT: sensor {s['sensor_id']} at {s['facility_id']} read "
                                  f"{s['min_c']} to {s['max_c']} C (safe range 2 to 8 C) in the window "
                                  f"starting {s['window_start'].isoformat()}. Check the vaccines.",
                             kind="fridge-alert")
        READINGS.inc(len(readings))
        print(f"sensor batch: readings={len(readings)} windows={len(summaries)} "
              f"alerts_total={int(ALERTS._value.get())}")

    consumer.close()
    print("sensor consumer stopped cleanly")


if __name__ == "__main__":
    main()
