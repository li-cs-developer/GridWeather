# GridWeather — Phase 3: Db2 Stored Procedure

## Prerequisites
- Phase 1 + Phase 2 complete
- `RAW.WEATHER_DAILY` has ~30 rows (from Phase 2)
- `RAW.PIPELINE_AUDIT` exists (created in Phase 1)

## Step 1: Load the stored procedure
```bash
cd ~/Storage/Projects/GridWeather
docker cp sql/02_sp_audit_load.sql gridweather-db2:/tmp/02_sp_audit_load.sql
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 -td@ -f /tmp/02_sp_audit_load.sql"
```

> **Why `-td@`?** The procedure body contains semicolons *inside* `BEGIN ... END`.
> Db2's CLI needs a different statement terminator to distinguish the
> procedure's internal `;` from the outer `;`. If you ran with default `;`
> terminator, the CLI would treat the first inner `;` as end-of-statement
> and choke on the rest.
>
> If your `02_sp_audit_load.sql` doesn't contain a trailing `@` delimiter
> after the `END;`, add one. Actually — **easier**: use the `db2 -tvf` form
> below, which reads the whole file in one shot and uses Db2's built-in
> SQL PL parser that handles nested semicolons natively.

**Simpler command** (recommended — use this instead of the `-td@` form above):

```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 -tvf /tmp/02_sp_audit_load.sql"
```

The `-tvf` form works because Db2's SQL PL parser inside the CLP understands
`BEGIN ... END` blocks and won't split on inner semicolons when running
from a file. If you hit issues, fall back to the `-td@` form and ensure
the file has a final `@` after the last `END;`.

## Step 2: Verify the procedure exists
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 \"SELECT ROUTINENAME, ROUTINESCHEMA FROM SYSCAT.ROUTINES WHERE ROUTINENAME = 'SP_PROCESS_RAW_WEATHER'\""
```
Expected: one row, `SP_PROCESS_RAW_WEATHER` in schema `RAW`.

## Step 3: Test the procedure — clean run
Baseline first:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT COUNT(*) FROM RAW.WEATHER_DAILY' && db2 'SELECT COUNT(*) FROM RAW.PIPELINE_AUDIT'"
```
Note both counts. Now call the procedure:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'CALL RAW.SP_PROCESS_RAW_WEATHER()'"
```
Expected: `Return Status = 0`

Recheck:
- `RAW.WEATHER_DAILY` count is **unchanged** (no dupes existed, nothing deleted)
- `RAW.PIPELINE_AUDIT` count is **+1**, with a `SUCCESS` row:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT * FROM RAW.PIPELINE_AUDIT ORDER BY audit_id DESC FETCH FIRST 3 ROWS ONLY'"
```

## Step 4: Test idempotency
Call it again:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'CALL RAW.SP_PROCESS_RAW_WEATHER()'"
```
- `RAW.WEATHER_DAILY` count unchanged
- `RAW.PIPELINE_AUDIT` count **+1 again** (so it now has 2 SUCCESS rows from your 2 calls)
- Both audit rows should show `rows_processed = <same number>` and `status = 'SUCCESS'`

## Step 5: Test the deduplication path (deliberate duplicate)
Insert a duplicate row with a *newer* `ingested_at` for an existing date:

```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  INSERT INTO RAW.WEATHER_DAILY
    (record_date, temp_max_c, temp_min_c, precipitation_mm, snowfall_cm, wind_max_kmh, ingested_at)
  SELECT
    record_date, temp_max_c, temp_min_c, precipitation_mm, snowfall_cm, wind_max_kmh,
    CURRENT TIMESTAMP
  FROM RAW.WEATHER_DAILY
  FETCH FIRST 1 ROWS ONLY
\""
```

Verify there are now two rows for that date:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT record_date, COUNT(*) FROM RAW.WEATHER_DAILY
  GROUP BY record_date HAVING COUNT(*) > 1
\""
```
Expected: one row showing `2`.

Call the procedure:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'CALL RAW.SP_PROCESS_RAW_WEATHER()'"
```

Verify the duplicate is gone:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT record_date, COUNT(*) FROM RAW.WEATHER_DAILY
  GROUP BY record_date HAVING COUNT(*) > 1
\""
```
Expected: **0 rows** (empty result set).

And that the *newer* row survived (the one with the later `ingested_at`):
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT record_date, ingested_at FROM RAW.WEATHER_DAILY
  WHERE record_date = (SELECT MIN(record_date) FROM RAW.WEATHER_DAILY)
\""
```
The `ingested_at` should match the duplicate you inserted (i.e., `CURRENT TIMESTAMP`
at insert time), not the original Phase 2 timestamp.

And that the audit log recorded the deletion:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT * FROM RAW.PIPELINE_AUDIT ORDER BY audit_id DESC FETCH FIRST 3 ROWS ONLY'"
```
`rows_processed` should still show the surviving count (the SP records
remaining rows, not deleted count — see note below).

## Phase 3 Done Checklist
- [ ] `RAW.SP_PROCESS_RAW_WEATHER` exists in `SYSCAT.ROUTINES`
- [ ] `CALL RAW.SP_PROCESS_RAW_WEATHER()` returns status 0
- [ ] Audit table gains a `SUCCESS` row per call
- [ ] Idempotent on repeat calls (no deletes when no dupes present)
- [ ] Deliberate duplicate is removed on next call
- [ ] Newer `ingested_at` row wins over older
- [ ] No `FAILURE` rows in `RAW.PIPELINE_AUDIT` (unless you deliberately broke something)

## Design Notes

### What "rows_processed" means
The SP records the **surviving row count** (after dedup), not the
delete count. Rationale: downstream consumers care about "how many
clean rows do we have?", not "how many duplicates did we remove?".
If you want both, add a `rows_deleted` column to `RAW.PIPELINE_AUDIT`
in Phase 1 or as an `ALTER TABLE` — I'd defer that to Phase 4 or 5
when we see what the DAG actually wants to log.

### Why deduplicate in a stored procedure at all?
dbt models *could* dedupe in SQL (`SELECT DISTINCT ON` equivalent via
`ROW_NUMBER()`), and Phase 4's `stg_weather.sql` will do exactly that
as a defense-in-depth measure. The SP's job is:
- Keep the RAW table small over time (bounded by number of unique dates),
  which matters because the Open-Meteo script writes a 30-day window
  every day — that's 30 duplicate rows per day without dedup.
- Produce a **durable, queryable audit trail** of pipeline health
  independent of the dbt run state.
- Exercise the "in-database control" pattern the blueprint calls for.

### Error handling behavior
On any `SQLEXCEPTION` the handler writes a `FAILURE` audit row and
re-raises as SQLSTATE `75000`. Airflow's `SQLExecuteQueryOperator`
(or a `PythonOperator` calling `ibm_db`) will see the non-zero
return code and fail the task — which is what you want in Phase 5.
The `FAILURE` audit row survives the re-raise because it was inserted
*inside* the handler before `SIGNAL`. Note: the SP does **not** commit
on the failure path — Db2 rolls back the failing transaction. If you
need the `FAILURE` audit row to be durable across the rollback, add a
`COMMIT;` inside the handler before the `SIGNAL`. For now, the
behavior is: failure row visible only if you query before disconnect;
Phase 5 will revisit if that's a problem.

### Re-running this file
`DROP PROCEDURE RAW.SP_PROCESS_RAW_WEATHER` at the top makes
re-running safe. If the procedure doesn't exist yet (first run),
the `DROP` errors — Db2's CLP continues and runs the `CREATE`.
That's fine for local dev; for CI you'd guard with
`IF EXISTS (SELECT 1 FROM SYSCAT.ROUTINES WHERE ...) THEN DROP ... END IF;`,
which the SQL PL `IF` construct supports.

## Troubleshooting

**`SQL0104N ... unexpected token "DELETE"` or similar parse error**
- The CLP is splitting the procedure body at an inner semicolon.
- Use `db2 -tvf /tmp/02_sp_audit_load.sql` (whole-file mode) instead of
  inline `db2 "..."` commands. If you used `-td@`, verify the file ends
  with `END@` (not `END;`).

**`SQL0204N "RAW.SP_PROCESS_RAW_WEATHER" is an undefined name`**
- The SP didn't get created. Check `SYSCAT.ROUTINES` with the Step 2 query.
- Common cause: schema `RAW` doesn't exist (you skipped Phase 1) or the
  connection user isn't `db2inst1` and lacks `CREATE PROCEDURE` in RAW.
  Re-run Phase 1 `01_init_schemas.sql` if the schema is missing.

**`SQL0428N` / alias issue on DELETE**
- Some Db2 versions don't allow a table alias on the outer DELETE target.
  Remove `w` and rewrite the correlated predicate:
  ```sql
  DELETE FROM RAW.WEATHER_DAILY
  WHERE EXISTS (
      SELECT 1
      FROM RAW.WEATHER_DAILY newer
      WHERE newer.record_date = RAW.WEATHER_DAILY.record_date
        AND newer.ingested_at > RAW.WEATHER_DAILY.ingested_at
  );
  ```
- Both forms are standard SQL; only the alias varies by version.

**`SQL2059N` / procedure returns -1 with `status = 'FAILURE'`**
- The error handler fired. Check:
  ```bash
  docker compose logs db2 | tail -50
  ```
  Look for the `SQLCODE=` from the signal message.
- Most likely causes: wrong `table_name` in audit insert (typo), or
  insufficient privileges on `RAW.PIPELINE_AUDIT` (fix with `GRANT`).

**`CHAR(v_sqlcode)` fails**
- Swap to `CAST(v_sqlcode AS VARCHAR(20))`. Both work on Db2 11.5;
  some 11.1 builds are pickier.

**Procedure exists but `CALL` fails with `SQL0440N`**
- Signature mismatch on `SPECIFIC` name. Drop and recreate:
  ```bash
  docker exec -it gridweather-db2 su - db2inst1 -c \
    "db2 connect to GWDB && db2 'DROP PROCEDURE RAW.SP_PROCESS_RAW_WEATHER'"
  ```
  Then reload `02_sp_audit_load.sql`.

## What Phase 3 deliberately does NOT do
- **No forecast dedup**: only `RAW.WEATHER_DAILY` is deduped here.
  `RAW.ENERGY_COMMUTE` gets the same treatment in Phase 4 (or via a
  sibling SP if you want symmetry — say the word and I'll add
  `SP_PROCESS_RAW_ENERGY_COMMUTE`, but it's not in the blueprint
  and the Excel loader is already idempotent via `row_exists()`).
- **No HDD or business logic**: that lives in dbt (Phase 4) so it's
  versioned, tested, and re-runnable without touching Db2.
- **No cross-table joins**: same reason — dbt's job.