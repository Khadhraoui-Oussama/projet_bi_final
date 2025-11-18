# ETL Script - How to Run

## Prerequisites

**✅ YES - You MUST have the original CSV files in this directory:**

The script expects these files in the same folder (`Scripts/`):
- `annual-co2-emissions-per-country.csv`
- `annual-co2-emissions-per-country.metadata.json`
- `electricity-prod-source-stacked.csv`
- `electricity-prod-source-stacked.metadata.json`
- `oil-production-by-country.csv`
- `oil-production-by-country.metadata.json`
- `production-vs-consumption-energy.csv`
- `production-vs-consumption-energy.metadata.json`
- `NYMEX_DL_TTF1 1D.csv`

## Step 1: Start Airflow Containers

```powershell
cd c:\Users\khadh\Desktop\ressources_mpi\ci\CI_2\BI\PROJET\airflow
docker compose up -d
```

Verify containers are running:
```powershell
docker ps
```

You should see `postgres-1` container running.

## Step 2: Expose PostgreSQL Port (if not already exposed)

Check if port 5432 is exposed in `docker-compose.yaml`. If not, add it:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    ports:
      - "5432:5432"  # Add this line if missing
```

Then restart:
```powershell
docker compose down
docker compose up -d
```

## Step 3: Install Python Dependencies

```powershell
cd c:\Users\khadh\Desktop\ressources_mpi\ci\CI_2\BI\PROJET\airflow\Scripts
pip install pandas numpy sqlalchemy psycopg2-binary
```

## Step 4: Run the ETL Script

```powershell
python et_analysis_and_execution.py
```

## What the Script Does

1. **EXTRACT**: Loads all CSV files and metadata
2. **ANALYZE**: Detects data quality issues
3. **GENERATE PLAN**: Creates transformation plan
4. **EXECUTE**: Cleans and transforms data
5. **SAVE**: Exports cleaned CSVs to `cleaned_data/` folder
6. **LOAD**: Loads cleaned data to PostgreSQL database

## Output

### Files Created:
- `cleaned_data/cleaned_*.csv` - Cleaned CSV files
- `cleaned_data/execution_log.json` - Detailed execution log
- `cleaned_data/cleaning_summary_report.txt` - Summary report
- `cleaned_data/postgres_load_summary.json` - Database load summary
- `et_plan.json` - ETL plan document

### PostgreSQL Tables Created:
- `cleaned_co2_emissions`
- `cleaned_electricity_production`
- `cleaned_oil_production`
- `cleaned_energy_prod_cons`
- `cleaned_nymex_gas_prices`

## Step 5: Query Your Data

### Using psql:
```powershell
docker exec -it postgres-1 psql -U airflow -d airflow
```

Then run SQL:
```sql
-- List all tables
\dt

-- View data
SELECT * FROM cleaned_co2_emissions LIMIT 10;
SELECT * FROM cleaned_electricity_production LIMIT 10;

-- Check row counts
SELECT COUNT(*) FROM cleaned_co2_emissions;
```

### Using Python:
```python
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine('postgresql+psycopg2://airflow:airflow@localhost:5432/airflow')

# Query data
df = pd.read_sql("SELECT * FROM cleaned_co2_emissions LIMIT 100", engine)
print(df.head())
```

### Using DBeaver/pgAdmin:
- Host: `localhost`
- Port: `5432`
- Database: `airflow`
- Username: `airflow`
- Password: `airflow`

## Troubleshooting

### Error: "No such file or directory"
**Solution**: Copy your CSV files to the `Scripts/` folder where the ETL script is located.

### Error: "Connection refused"
**Solution**: 
1. Check containers: `docker ps`
2. Ensure PostgreSQL port is exposed in docker-compose.yaml
3. Restart containers: `docker compose restart postgres`

### Error: "Module not found: psycopg2"
**Solution**: `pip install psycopg2-binary`

### Running Script Inside Docker (Alternative)
If you want to run the script inside the Airflow container:

```powershell
# Copy script and data to container
docker cp et_analysis_and_execution.py airflow-worker-1:/opt/airflow/
docker cp *.csv airflow-worker-1:/opt/airflow/
docker cp *.json airflow-worker-1:/opt/airflow/

# Run inside container
docker exec -it airflow-worker-1 bash
cd /opt/airflow
pip install psycopg2-binary sqlalchemy
python et_analysis_and_execution.py
```

Then change `DB_HOST = 'postgres'` in the script (line 22).

## Next Steps

After loading data to PostgreSQL, you can:
1. Create Airflow DAGs to automate this ETL
2. Build visualizations using the cleaned data
3. Create data marts for specific analyses
4. Set up scheduled updates
