# Airflow DAG Setup Instructions

## What Was Created

Created `dags/energy_etl_dag.py` - A production-ready Airflow DAG that:
- Loads CSV files and metadata
- Cleans and transforms data
- Loads to PostgreSQL
- Generates execution reports

## Setup Steps

### 1. Create Data Directory in dags/

```powershell
cd c:\Users\khadh\Desktop\ressources_mpi\ci\CI_2\BI\PROJET\airflow
mkdir dags\data
```

### 2. Copy Your CSV Files to dags/data/

```powershell
# Copy all your CSV and JSON files
copy Scripts\*.csv dags\data\
copy Scripts\*.json dags\data\
```

Required files in `dags/data/`:
- `annual-co2-emissions-per-country.csv`
- `annual-co2-emissions-per-country.metadata.json`
- `electricity-prod-source-stacked.csv`
- `electricity-prod-source-stacked.metadata.json`
- `oil-production-by-country.csv`
- `oil-production-by-country.metadata.json`
- `production-vs-consumption-energy.csv`
- `production-vs-consumption-energy.metadata.json`
- `NYMEX_DL_TTF1 1D.csv`

### 3. Restart Airflow to Load the DAG

```powershell
docker compose restart airflow-webserver airflow-scheduler
```

Wait 30 seconds for restart, then check:
```powershell
docker compose logs airflow-scheduler | Select-String -Pattern "energy_data_etl_pipeline"
```

### 4. Access Airflow Web UI

Open browser: http://localhost:8080

**Credentials:**
- Username: `airflow`
- Password: `airflow`

### 5. Find and Enable Your DAG

1. In the Airflow UI, you should see: **`energy_data_etl_pipeline`**
2. Toggle the switch to **ON** (enable the DAG)
3. Click on the DAG name to see details

### 6. Trigger the DAG Manually

1. Click the **Play button** (▶) on the right side
2. Click **"Trigger DAG"**
3. Watch the execution in real-time

## DAG Structure

```
energy_data_etl_pipeline
│
├── load_data          (Load CSV files)
│   └── XCom: dataset keys
│
├── clean_transform    (Clean & transform data)
│   └── XCom: cleaned datasets
│
├── load_postgres      (Load to PostgreSQL)
│   └── XCom: load summary
│
└── generate_report    (Create execution report)
    └── XCom: final report
```

## Monitoring Execution

### View Task Logs
1. Click on the DAG
2. Click **Graph** view
3. Click any task (green box = success, red = failed)
4. Click **Log** to see detailed output

### View Task Details
- **Grid View**: See all historical runs
- **Graph View**: See task dependencies
- **Calendar View**: See execution schedule
- **Code View**: See the DAG code

## Configuration Options

### Change Schedule

Edit `dags/energy_etl_dag.py`, line 34:
```python
schedule_interval='@daily',  # Options: '@hourly', '@weekly', '@monthly', None (manual only)
```

### Change Data Directory

Edit line 37:
```python
DATA_DIR = Path('/opt/airflow/dags/data')  # Change this path if needed
```

### Add Email Notifications

Edit default_args (lines 18-25):
```python
default_args = {
    'owner': 'your_name',
    'email': ['your_email@example.com'],
    'email_on_failure': True,
    'email_on_retry': True,
}
```

## PostgreSQL Connection (Optional)

The DAG uses the default `postgres_default` connection. To create a custom one:

1. Airflow UI → **Admin** → **Connections** → **Add**
2. Fill in:
   - Connection Id: `postgres_energy_data`
   - Connection Type: `Postgres`
   - Host: `postgres`
   - Schema: `airflow`
   - Login: `airflow`
   - Password: `airflow`
   - Port: `5432`

3. Update DAG line 197:
```python
postgres_hook = PostgresHook(postgres_conn_id='postgres_energy_data')
```

## View Results in pgAdmin

After successful DAG run:

1. Open pgAdmin: http://localhost:5050
2. Navigate to: Servers → Airflow PostgreSQL → Databases → airflow → Schemas → public → Tables
3. See your tables:
   - `cleaned_co2_emissions`
   - `cleaned_electricity_production`
   - `cleaned_oil_production`
   - `cleaned_energy_prod_cons`
   - `cleaned_nymex_gas_prices`

## Troubleshooting

### DAG doesn't appear in UI
```powershell
# Check for syntax errors
docker exec -it airflow-scheduler python /opt/airflow/dags/energy_etl_dag.py

# Check scheduler logs
docker compose logs airflow-scheduler -f
```

### "File not found" errors
- Make sure CSV files are in `dags/data/` directory
- Check the DATA_DIR path in the DAG (line 37)
- Verify files are visible inside container:
```powershell
docker exec -it airflow-scheduler ls -la /opt/airflow/dags/data/
```

### Import errors
```powershell
# Install missing packages in Airflow
docker exec -it airflow-worker pip install pandas numpy sqlalchemy psycopg2-binary
docker compose restart airflow-scheduler airflow-worker
```

### PostgreSQL connection errors
- Check postgres container is running: `docker ps`
- Verify connection in Airflow UI: Admin → Connections → postgres_default

## Testing the DAG

### Test Individual Tasks
```powershell
# Test load_data task
docker exec -it airflow-scheduler airflow tasks test energy_data_etl_pipeline load_data 2025-11-19

# Test clean_transform task
docker exec -it airflow-scheduler airflow tasks test energy_data_etl_pipeline clean_transform 2025-11-19

# Test load_postgres task
docker exec -it airflow-scheduler airflow tasks test energy_data_etl_pipeline load_postgres 2025-11-19
```

### Run Full DAG
```powershell
# Trigger via CLI
docker exec -it airflow-scheduler airflow dags trigger energy_data_etl_pipeline

# Check status
docker exec -it airflow-scheduler airflow dags list-runs -d energy_data_etl_pipeline
```

## Quick Commands

```powershell
# View DAG status
docker exec -it airflow-scheduler airflow dags list

# Enable DAG
docker exec -it airflow-scheduler airflow dags unpause energy_data_etl_pipeline

# Disable DAG
docker exec -it airflow-scheduler airflow dags pause energy_data_etl_pipeline

# Trigger DAG
docker exec -it airflow-scheduler airflow dags trigger energy_data_etl_pipeline

# View logs
docker compose logs airflow-scheduler -f --tail=100
```

## Next Steps

1. ✅ DAG created
2. 🔄 Copy CSV files to `dags/data/`
3. 🔄 Restart Airflow
4. 🔄 Enable DAG in UI
5. 🔄 Trigger and monitor execution
6. 🔄 View results in pgAdmin

Airflow UI: http://localhost:8080
pgAdmin: http://localhost:5050
