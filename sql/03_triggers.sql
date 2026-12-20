-- ============================================
-- GridWeather: Phase 6 — Triggers
--
-- 1. BEFORE INSERT validation guardrails (row-level)
-- 2. AFTER INSERT audit trail (row-level)
--
-- Terminator is @ (use: db2 -td@ -f ...)
--
-- Note on statement-level audit triggers:
-- The original plan called for `FOR EACH STATEMENT` audit
-- triggers using a transition table (`NEW_TABLE AS nt`)
-- and a `SELECT COUNT(*) FROM nt`. Db2 rejects that with
-- SQL0696N reason code 4 — transition tables cannot be
-- referenced by aggregates, subqueries, or cursor
-- declarations in the trigger body. The supported pattern
-- is row-level audit (one audit row per inserted row), so
-- the audit triggers below use `FOR EACH ROW`.
--
-- The `source` column was added to RAW.PIPELINE_AUDIT
-- in the earlier (partially applied) Phase 6 load. If
-- you are loading this file into a fresh database, run
-- the ALTER TABLE below first.
-- ============================================

-- --------------------------------------------
-- ALTER: add `source` column to PIPELINE_AUDIT
-- (uncomment on a fresh database; the column
-- already exists in the current GWDB)
-- --------------------------------------------
-- ALTER TABLE RAW.PIPELINE_AUDIT
--     ADD COLUMN source VARCHAR(32) DEFAULT 'UNKNOWN'@

-- --------------------------------------------
-- Trigger 1: Weather validation (row-level)
-- --------------------------------------------
CREATE OR REPLACE TRIGGER RAW.TRG_WEATHER_VALIDATE
BEFORE INSERT ON RAW.WEATHER_DAILY
REFERENCING NEW AS n
FOR EACH ROW
BEGIN
    IF n.temp_max_c IS NOT NULL
       AND n.temp_min_c IS NOT NULL
       AND n.temp_max_c < n.temp_min_c
    THEN
        SIGNAL SQLSTATE '75001'
            SET MESSAGE_TEXT = 'temp_max_c must be >= temp_min_c';
    END IF;

    IF n.temp_max_c > 60 OR n.temp_max_c < -60 THEN
        SIGNAL SQLSTATE '75002'
            SET MESSAGE_TEXT = 'temp_max_c out of physical range [-60, 60]';
    END IF;

    IF n.temp_min_c > 60 OR n.temp_min_c < -60 THEN
        SIGNAL SQLSTATE '75003'
            SET MESSAGE_TEXT = 'temp_min_c out of physical range [-60, 60]';
    END IF;

    IF n.precipitation_mm < 0 THEN
        SIGNAL SQLSTATE '75004'
            SET MESSAGE_TEXT = 'precipitation_mm must be >= 0';
    END IF;

    IF n.snowfall_cm < 0 THEN
        SIGNAL SQLSTATE '75005'
            SET MESSAGE_TEXT = 'snowfall_cm must be >= 0';
    END IF;

    IF n.wind_max_kmh < 0 THEN
        SIGNAL SQLSTATE '75006'
            SET MESSAGE_TEXT = 'wind_max_kmh must be >= 0';
    END IF;

    IF n.record_date > CURRENT DATE + 1 DAY THEN
        SIGNAL SQLSTATE '75007'
            SET MESSAGE_TEXT = 'record_date cannot be more than 1 day in the future';
    END IF;
END@

-- --------------------------------------------
-- Trigger 2: Excel log validation (row-level)
-- --------------------------------------------
CREATE OR REPLACE TRIGGER RAW.TRG_ENERGY_VALIDATE
BEFORE INSERT ON RAW.ENERGY_COMMUTE
REFERENCING NEW AS n
FOR EACH ROW
BEGIN
    IF n.kwh_used IS NOT NULL AND n.kwh_used < 0 THEN
        SIGNAL SQLSTATE '75101'
            SET MESSAGE_TEXT = 'kwh_used must be >= 0';
    END IF;

    IF n.gas_m3 IS NOT NULL AND n.gas_m3 < 0 THEN
        SIGNAL SQLSTATE '75102'
            SET MESSAGE_TEXT = 'gas_m3 must be >= 0';
    END IF;

    IF n.commute_minutes IS NOT NULL
       AND (n.commute_minutes < 0 OR n.commute_minutes > 1440)
    THEN
        SIGNAL SQLSTATE '75103'
            SET MESSAGE_TEXT = 'commute_minutes must be in [0, 1440]';
    END IF;

    IF n.log_date > CURRENT DATE THEN
        SIGNAL SQLSTATE '75104'
            SET MESSAGE_TEXT = 'log_date cannot be in the future';
    END IF;
END@

-- --------------------------------------------
-- Trigger 3: Weather audit (row-level)
-- Fires once per inserted row.
-- --------------------------------------------
CREATE OR REPLACE TRIGGER RAW.TRG_WEATHER_AUDIT
AFTER INSERT ON RAW.WEATHER_DAILY
REFERENCING NEW AS n
FOR EACH ROW
BEGIN
    INSERT INTO RAW.PIPELINE_AUDIT
        (table_name, rows_processed, status, source)
    VALUES
        ('RAW.WEATHER_DAILY', 1, 'SUCCESS', 'TRIGGER_WEATHER_INGEST');
END@

-- --------------------------------------------
-- Trigger 4: Excel log audit (row-level)
-- --------------------------------------------
CREATE OR REPLACE TRIGGER RAW.TRG_ENERGY_AUDIT
AFTER INSERT ON RAW.ENERGY_COMMUTE
REFERENCING NEW AS n
FOR EACH ROW
BEGIN
    INSERT INTO RAW.PIPELINE_AUDIT
        (table_name, rows_processed, status, source)
    VALUES
        ('RAW.ENERGY_COMMUTE', 1, 'SUCCESS', 'TRIGGER_EXCEL_INGEST');
END@