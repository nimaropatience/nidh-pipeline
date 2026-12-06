"""Schema check: what a batch from a tablet must look like (Annex B fields).

The API only checks the SHAPE of each record here (required fields, types, formats).
Range checks such as "dose_no must be 1 to 3" are done later by the processor,
so a bad value goes to vax.rejects instead of blocking the whole batch.
"""
from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class VaxRecord(BaseModel):
    record_id: UUID                                  # made on the tablet, the idempotency key
    child_id: str = Field(pattern=r"^SYN-\d{10}$")   # synthetic children only (Annex B)
    facility_id: str = Field(pattern=r"^F\d{4}$")
    district_id: str = Field(pattern=r"^D\d{3}$")
    vaccine_code: str
    dose_no: int
    batch_no: str
    device_id: str
    administered_at: datetime
    device_ts: datetime                              # tablet clock, may be wrong
    payload: str = ""                                # padding to about 1 KB


class SyncBatch(BaseModel):
    device_id: str
    facility_id: str = Field(pattern=r"^F\d{4}$")
    records: list[VaxRecord] = Field(min_length=1, max_length=500)   # at most 500 per batch
