-- NIDH schema (matches the Milestone 1 data model)
-- Safe to run more than once.
CREATE DATABASE IF NOT EXISTS nidh;
USE nidh;

-- Source of truth: one row per dose given.
CREATE TABLE IF NOT EXISTS vaccination_record (
    record_id       UUID PRIMARY KEY,                 -- client UUID v4 = idempotency key
    child_id        STRING NOT NULL,                  -- SYN- + 10 digits (synthetic only)
    vaccine_code    STRING NOT NULL CHECK (vaccine_code IN ('BCG','OPV','PENTA','PCV','ROTA','IPV','MCV')),
    dose_no         INT2   NOT NULL CHECK (dose_no BETWEEN 1 AND 3),
    facility_id     STRING NOT NULL,
    district_id     STRING NOT NULL,
    batch_no        STRING,
    device_id       STRING,
    administered_at TIMESTAMPTZ NOT NULL,
    device_ts       TIMESTAMPTZ NOT NULL,             -- tablet clock, may be wrong
    received_at     TIMESTAMPTZ NOT NULL,             -- server clock, used for ordering
    skew_seconds    INT8 NOT NULL DEFAULT 0,
    skew_flag       BOOL NOT NULL DEFAULT false,      -- true if the clocks differ by more than 10 min
    version         INT4 NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload         JSONB,
    CONSTRAINT uq_child_dose UNIQUE (child_id, vaccine_code, dose_no),   -- no second copy of the same dose
    INDEX idx_district_time (district_id, administered_at) USING HASH    -- hash-sharded, no hot end
);

-- Pre-aggregated totals for dashboards (kept up to date by the processor).
CREATE TABLE IF NOT EXISTS district_coverage (
    district_id   STRING NOT NULL,
    day           DATE   NOT NULL,
    vaccine_code  STRING NOT NULL,
    dose_no       INT2   NOT NULL,
    doses_given   INT8   NOT NULL DEFAULT 0,
    coverage_pct  DECIMAL(5,2),                       -- needs target population, left empty in the prototype
    refreshed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (district_id, day, vaccine_code, dose_no)
);

-- Records that failed validation (copy of the dead-letter topic).
CREATE TABLE IF NOT EXISTS reject_store (
    reject_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    record_id     UUID,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    reason_code   STRING NOT NULL,
    error_detail  STRING,
    attempts      INT2 NOT NULL DEFAULT 1,
    status        STRING NOT NULL DEFAULT 'new',      -- new / replayed
    raw_payload   JSONB,
    INDEX (record_id)
);

-- 5-minute fridge temperature summaries.
CREATE TABLE IF NOT EXISTS sensor_reading_agg (
    sensor_id     STRING NOT NULL,
    window_start  TIMESTAMPTZ NOT NULL,
    facility_id   STRING NOT NULL,
    min_c         DECIMAL(4,1),
    max_c         DECIMAL(4,1),
    avg_c         DECIMAL(4,1),
    n_readings    INT4,
    breach        BOOL NOT NULL DEFAULT false,        -- outside 2 to 8 degrees C
    PRIMARY KEY (sensor_id, window_start),
    INDEX (facility_id)
);

-- Roles and mock users (synthetic only).
CREATE TABLE IF NOT EXISTS roles (
    role_id      INT PRIMARY KEY,
    name         STRING UNIQUE NOT NULL,
    permissions  JSONB
);
CREATE TABLE IF NOT EXISTS users (
    user_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username     STRING UNIQUE NOT NULL,
    role_id      INT NOT NULL REFERENCES roles (role_id),
    district_id  STRING,                              -- only for district officers
    api_key      STRING UNIQUE NOT NULL,              -- MOCK key for the prototype (production: JWT / SSO)
    active       BOOL NOT NULL DEFAULT true
);

-- Who read what, including refused (403) requests. Append-only.
CREATE TABLE IF NOT EXISTS audit_log (
    audit_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    user_id      UUID,
    action       STRING NOT NULL,                     -- READ / UPDATE / DENY
    resource     STRING NOT NULL,
    district_id  STRING,
    outcome      INT2 NOT NULL,                       -- 200 / 403
    old_value    JSONB,
    INDEX (ts)
);

UPSERT INTO roles VALUES
    (1, 'public',           '{"coverage": "national"}'),
    (2, 'district_officer', '{"coverage": "own_district"}'),
    (3, 'national_analyst', '{"coverage": "all_districts"}'),
    (4, 'admin',            '{"coverage": "all_districts"}');

INSERT INTO users (username, role_id, district_id, api_key) VALUES
    ('officer_d001', 2, 'D001', 'mock-officer-d001'),
    ('officer_d002', 2, 'D002', 'mock-officer-d002'),
    ('analyst_1',    3, NULL,   'mock-analyst-1')
ON CONFLICT (username) DO NOTHING;

-- App user with limited rights: cannot UPDATE or DELETE the audit log.
CREATE USER IF NOT EXISTS nidh_app;
GRANT SELECT, INSERT, UPDATE ON vaccination_record, district_coverage, reject_store, sensor_reading_agg TO nidh_app;
GRANT SELECT ON roles, users TO nidh_app;
GRANT SELECT, INSERT ON audit_log TO nidh_app;
