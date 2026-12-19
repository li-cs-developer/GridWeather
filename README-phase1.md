# GridWeather — Phase 1: Infrastructure Setup

## Prerequisites
- Docker Desktop running on Ubuntu 26.04 with ≥8 GB RAM allocated
- `docker` and `docker compose` available in your shell
- Ports 50000 (Db2) and 8080 (Airflow) free

## Step 1: Configure environment
```bash
cd ~/Storage/Projects/GridWeather
cp .env.example .env
# Edit .env and set DB2INST1_PASSWORD and AIRFLOW_ADMIN_PASSWORD
nano .env
```

## Step 2: Create required folders
```bash
mkdir -p dags scripts sql data logs
touch data/.gitkeep
```

## Step 3: Build and start the stack
```bash
docker compose build --no-cache
docker compose up -d
```

Db2 takes **2–4 minutes** to initialize on first start. Monitor with:
```bash
docker compose logs -f db2
```
Wait until you see `Db2 is ready for connections` or the healthcheck turns healthy:
```bash
docker compose ps
```

## Step 4: Verify Db2 connectivity
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GRIDWEATHER"
```
Expected output includes `Database Connection Information` and `SQL authorization ID = DB2INST1`.

## Step 5: Run schema initialization
```bash
docker cp sql/01_init_schemas.sql gridweather-db2:/tmp/01_init_schemas.sql
docker exec -it gridweather-db2 su - db2inst1 -c "db2 -tvf /tmp/01_init_schemas.sql"
```

You should see `CREATE SCHEMA` three times, `CREATE TABLE` three times, and `COMMIT`.

## Step 6: Verify schemas and tables exist
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GRIDWEATHER && db2 'SELECT SCHEMANAME FROM SYSCAT.SCHEMAS WHERE SCHEMANAME IN (''RAW'',''STAGING'',''ANALYTICS'')'"
```
Expected: three rows — `RAW`, `STAGING`, `ANALYTICS`.

```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GRIDWEATHER && db2 'SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = ''RAW'''"
```
Expected: `WEATHER_DAILY`, `ENERGY_COMMUTE`, `PIPELINE_AUDIT`.

## Step 7: Verify Airflow is up
Open **http://localhost:8080** in your browser.
- Username: `admin`
- Password: the value you set for `AIRFLOW_ADMIN_PASSWORD` in `.env`

You should see the Airflow UI with zero DAGs (Phase 5 adds the DAG).

## Phase 1 Done Checklist
- [ ] `docker compose ps` shows `gridweather-db2`, `gridweather-postgres`, `gridweather-airflow-webserver`, `gridweather-airflow-scheduler` all running/healthy
- [ ] `db2 connect to GRIDWEATHER` succeeds
- [ ] `RAW`, `STAGING`, `ANALYTICS` schemas exist
- [ ] `RAW.WEATHER_DAILY`, `RAW.ENERGY_COMMUTE`, `RAW.PIPELINE_AUDIT` tables exist
- [ ] Airflow UI loads at `localhost:8080`

## Troubleshooting

**Db2 container restarts or stays unhealthy**
- Check logs: `docker compose logs db2 | tail -50`
- Most common cause: insufficient memory. Ensure Docker Desktop has ≥8 GB allocated.
- If the healthcheck times out but Db2 is actually up, the healthcheck may need a longer `start_period`. Edit `docker-compose.yml` and increase to `180s`.

**Airflow webserver can't connect to Postgres**
- Ensure `postgres` service is healthy first: `docker compose ps`
- The `airflow-init` service must complete successfully before webserver starts.

**Port already in use**
- Check `sudo lsof -i :50000` and `sudo lsof -i :8080`
- Edit `docker-compose.yml` port mappings if needed.

**`ibm-dbt-db2` pip install fails during build**
- Comment out that line in `Dockerfile.airflow`, rebuild, and add it back in Phase 4 when dbt is configured. Phase 1 only needs `ibm_db` and the Airflow provider.