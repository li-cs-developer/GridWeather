-- ============================================
-- GridWeather: Phase 3 — Stored Procedure for
-- raw weather deduplication + audit logging.
--
-- Run against the GWDB database.
-- Requires Phase 1 schemas/tables to exist.
-- Requires Phase 6 (03_triggers.sql) to have
-- added the `source` column to RAW.PIPELINE_AUDIT.
--
-- Terminator is @ (use: db2 -td@ -f ...)
-- ============================================

-- --------------------------------------------
-- Drop existing procedure if re-running
-- --------------------------------------------
DROP PROCEDURE RAW.SP_PROCESS_RAW_WEATHER@

-- --------------------------------------------
-- Procedure body
--
-- Behaviour:
--   1. Deduplicate RAW.WEATHER_DAILY on record_date,
--      keeping only the row with the latest ingested_at
--      per date. Older duplicates are deleted.
--   2. Count the surviving rows.
--   3. Insert a summary row into RAW.PIPELINE_AUDIT
--      with table_name = 'RAW.WEATHER_DAILY', the
--      rows_processed count, status = 'SUCCESS', and
--      source = 'SP_PROCESS_RAW_WEATHER'.
--   4. On any error, log status = 'FAILURE' with
--      source = 'SP_PROCESS_RAW_WEATHER' and
--      re-raise the condition so the caller sees it.
--
-- Idempotent: safe to call repeatedly. Second call
-- will delete 0 rows and audit again with the same
-- surviving count.
-- --------------------------------------------
CREATE OR REPLACE PROCEDURE RAW.SP_PROCESS_RAW_WEATHER()
LANGUAGE SQL
SPECIFIC SP_PROCESS_RAW_WEATHER
DYNAMIC RESULT SETS 0
MODIFIES SQL DATA
BEGIN

    -- ----------------------------------------
    -- Db2 requires SQLCODE and SQLSTATE to be
    -- declared as standalone variables; they cannot
    -- be used as DEFAULT values inside DECLARE.
    -- ----------------------------------------
    DECLARE SQLCODE INTEGER DEFAULT 0;
    DECLARE SQLSTATE CHAR(5) DEFAULT '00000';
    DECLARE v_rows_deleted   INTEGER DEFAULT 0;
    DECLARE v_rows_remaining INTEGER DEFAULT 0;

    -- ----------------------------------------
    -- Error handler: log failure and re-raise
    -- ----------------------------------------
    DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
    BEGIN
        DECLARE v_sqlcode  INTEGER;
        DECLARE v_sqlstate CHAR(5);
        DECLARE v_msg      VARCHAR(1024);

        SET v_sqlcode  = SQLCODE;
        SET v_sqlstate = SQLSTATE;

        SET v_msg = 'SP_PROCESS_RAW_WEATHER failed: SQLCODE='
                    || CAST(v_sqlcode AS VARCHAR(20))
                    || ' SQLSTATE=' || v_sqlstate;

        INSERT INTO RAW.PIPELINE_AUDIT
            (table_name, rows_processed, status, source)
        VALUES
            ('RAW.WEATHER_DAILY', -1, 'FAILURE', 'SP_PROCESS_RAW_WEATHER');

        -- Re-raise the condition so the caller / Airflow sees the failure
        SIGNAL SQLSTATE '75000' SET MESSAGE_TEXT = v_msg;
    END;

    -- ----------------------------------------
    -- Step 1: Deduplicate
    -- Keep the row with the max ingested_at per record_date.
    -- Tie-break: if somehow two rows share the exact same
    -- (record_date, ingested_at), the PK makes that impossible,
    -- so max(ingested_at) is sufficient.
    -- ----------------------------------------
    DELETE FROM RAW.WEATHER_DAILY w
    WHERE EXISTS (
        SELECT 1
        FROM RAW.WEATHER_DAILY newer
        WHERE newer.record_date = w.record_date
          AND newer.ingested_at > w.ingested_at
    );

    -- Db2 diagnostic item after DELETE is ROW_COUNT
    -- (NUMBER OF ROWS DELETED is not valid Db2 LUW syntax).
    GET DIAGNOSTICS v_rows_deleted = ROW_COUNT;

    -- ----------------------------------------
    -- Step 2: Count surviving rows
    -- ----------------------------------------
    SELECT COUNT(*)
      INTO v_rows_remaining
      FROM RAW.WEATHER_DAILY;

    -- ----------------------------------------
    -- Step 3: Audit log (success path)
    -- ----------------------------------------
    INSERT INTO RAW.PIPELINE_AUDIT
        (table_name, rows_processed, status, source)
    VALUES
        ('RAW.WEATHER_DAILY', v_rows_remaining, 'SUCCESS', 'SP_PROCESS_RAW_WEATHER');

    -- Note: COMMIT is not allowed inside a Db2 SQL PL
    -- routine. The caller is responsible for committing.

END@