"""Quick manual test: sends one small batch to the ingestion API and prints the answer.

Run it inside a container:   docker exec api-1 python -m api.try_batch
(The real load comes from the generator in Step 6.)
"""
import uuid
from datetime import datetime, timedelta, timezone

import requests

now = datetime.now(timezone.utc)


def record(skew_minutes=0):
    return {
        "record_id": str(uuid.uuid4()),
        "child_id": "SYN-" + str(uuid.uuid4().int)[:10],
        "facility_id": "F0001", "district_id": "D001",
        "vaccine_code": "BCG", "dose_no": 1,
        "batch_no": "SYN-BATCH-01", "device_id": "SYN-TAB-0001",
        "administered_at": now.isoformat(),
        "device_ts": (now + timedelta(minutes=skew_minutes)).isoformat(),
        "payload": "x" * 800,
    }


batch = {"device_id": "SYN-TAB-0001", "facility_id": "F0001",
         "records": [record(), record(), record(skew_minutes=45)]}   # the third has a wrong clock

r = requests.post("http://localhost:8000/v1/sync", json=batch,
                  headers={"Authorization": "Bearer mock-device-token"}, timeout=15)
print("HTTP", r.status_code)
print(r.json())
