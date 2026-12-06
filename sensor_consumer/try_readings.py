"""Quick manual test: sends 10 fridge readings straight to sensor.readings (acting as the sensor gateway).
One of them is too warm (11.5 C), so a fridge alert should appear in results/sms_mock.log.

Run it inside a container:   docker exec sensor-consumer python -m sensor_consumer.try_readings
(The full sensor load comes from the generator in Step 6.)
"""
import json
import os
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

p = Producer({"bootstrap.servers": os.getenv("BROKERS", "redpanda-1:9092"), "acks": "1"})
now = datetime.now(timezone.utc)
for i in range(10):
    temp = 11.5 if i == 7 else 4.0 + (i % 3) * 0.5          # reading 7 is out of range
    reading = {"sensor_id": "SYN-SENSOR-0001", "facility_id": "F0001",
               "ts": (now - timedelta(minutes=9 - i)).isoformat(), "temp_c": temp}
    p.produce("sensor.readings", key=reading["sensor_id"], value=json.dumps(reading).encode())
p.flush(10)
print("sent 10 readings (one at 11.5 C)")
