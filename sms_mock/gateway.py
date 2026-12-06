"""Mock SMS gateway (Annex B): never sends a real SMS, it only appends a line to a log file."""
import os
from datetime import datetime, timezone

SMS_LOG = os.getenv("SMS_LOG", "/results/sms_mock.log")


def send(to: str, text: str, kind: str = "reminder"):
    os.makedirs(os.path.dirname(SMS_LOG), exist_ok=True)
    with open(SMS_LOG, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now(timezone.utc).isoformat()}  [{kind}]  to={to}  {text}\n")
