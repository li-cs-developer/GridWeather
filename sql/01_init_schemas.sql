-- ============================================
-- GridWeather: Phase 1 Schema Initialization
-- Run against the GRIDWEATHER database
-- ============================================

-- Create schemas
CREATE SCHEMA RAW;
CREATE SCHEMA STAGING;
CREATE SCHEMA ANALYTICS;

-- ============================================
-- RAW.WEATHER_DAILY
-- Landing zone for Open-Meteo API records
-- ============================================
CREATE TABLE RAW.WEATHER_DAILY (
    record_date       DATE           NOT NULL,
    temp_max_c        DECIMAL(6,2),
    temp_min_c        DECIMAL(6,2),
    precipitation_mm  DECIMAL(8,2),
    snowfall_cm       DECIMAL(8,2),
    wind_max_kmh      DECIMAL(8,2),
    ingested_at       TIMESTAMP      NOT NULL DEFAULT CURRENT TIMESTAMP,
    PRIMARY KEY (record_date, ingested_at)
);

-- ============================================
-- RAW.ENERGY_COMMUTE
-- Landing zone for Excel personal logs
-- ============================================
CREATE TABLE RAW.ENERGY_COMMUTE (
    log_date          DATE           NOT NULL,
    kwh_used          DECIMAL(10,2),
    gas_m3            DECIMAL(10,2),
    commute_minutes   INTEGER,
    transport_mode    VARCHAR(50),
    notes             VARCHAR(500),
    ingested_at       TIMESTAMP      NOT NULL DEFAULT CURRENT TIMESTAMP,
    PRIMARY KEY (log_date, ingested_at)
);

-- ============================================
-- RAW.PIPELINE_AUDIT
-- Execution metadata for stored procedure runs
-- ============================================
CREATE TABLE RAW.PIPELINE_AUDIT (
    audit_id          INTEGER        NOT NULL GENERATED ALWAYS AS IDENTITY,
    run_timestamp     TIMESTAMP      NOT NULL DEFAULT CURRENT TIMESTAMP,
    table_name        VARCHAR(128)   NOT NULL,
    rows_processed    INTEGER,
    status            VARCHAR(50),
    PRIMARY KEY (audit_id)
);

-- ============================================
-- Grant privileges to db2inst1 (owner already has them,
-- but explicit grants help if you add users later)
-- ============================================
GRANT ALL ON SCHEMA RAW TO USER db2inst1;
GRANT ALL ON SCHEMA STAGING TO USER db2inst1;
GRANT ALL ON SCHEMA ANALYTICS TO USER db2inst1;
GRANT ALL ON TABLE RAW.WEATHER_DAILY TO USER db2inst1;
GRANT ALL ON TABLE RAW.ENERGY_COMMUTE TO USER db2inst1;
GRANT ALL ON TABLE RAW.PIPELINE_AUDIT TO USER db2inst1;

COMMIT;