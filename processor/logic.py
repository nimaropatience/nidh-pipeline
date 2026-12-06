"""The processor's decisions, kept separate so they are easy to test and explain.

For every message from vax.records:
  * parse it              -> if it cannot even be read, it is a POISON message (goes to vax.dlq after 3 tries)
  * range-validate it     -> if a value is wrong, it is INVALID (goes to vax.rejects + reject_store)
  * otherwise it is VALID -> upsert into vaccination_record
"""
import json
from collections import Counter
from datetime import datetime, timedelta, timezone

VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}
MAX_DOSE = {"BCG": 1, "OPV": 3, "PENTA": 3, "PCV": 3, "ROTA": 2, "IPV": 1, "MCV": 2}
MAX_ATTEMPTS = 3                     # after 3 failed attempts a message is treated as poison


class Poison(Exception):
    """The message cannot be processed at all (for example it is not valid JSON)."""


def parse(raw: bytes) -> dict:
    try:
        rec = json.loads(raw)
    except Exception as e:
        raise Poison(f"not valid JSON: {e}")
    if not isinstance(rec, dict) or "record_id" not in rec:
        raise Poison("not a vaccination record")
    return rec


def validate(rec: dict) -> str | None:
    """Range validation. Returns a reason code if the record is invalid, or None if it is fine."""
    if rec.get("vaccine_code") not in VACCINES:
        return "bad_vaccine_code"
    dose = rec.get("dose_no")
    if not isinstance(dose, int) or dose < 1 or dose > MAX_DOSE[rec["vaccine_code"]]:
        return "dose_out_of_range"
    try:
        given = datetime.fromisoformat(rec["administered_at"])
        received = datetime.fromisoformat(rec["received_at"])
    except Exception:
        return "bad_timestamp"
    if given > received + timedelta(days=1):
        return "administered_in_future"
    if given < datetime(2020, 1, 1, tzinfo=timezone.utc):
        return "administered_too_old"
    return None


def coverage_increments(rows) -> Counter:
    """Count newly stored doses per (district, day, vaccine, dose) for district_coverage."""
    c = Counter()
    for r in rows:
        day = datetime.fromisoformat(r["administered_at"]).date()
        c[(r["district_id"], day, r["vaccine_code"], r["dose_no"])] += 1
    return c


def next_dose_reminder(rec: dict) -> str | None:
    """Text for the mock SMS gateway if the child needs another dose of this vaccine."""
    if rec["dose_no"] < MAX_DOSE[rec["vaccine_code"]]:
        return (f"Reminder: child {rec['child_id']} is due for {rec['vaccine_code']} "
                f"dose {rec['dose_no'] + 1} in about 4 weeks at facility {rec['facility_id']}.")
    return None
