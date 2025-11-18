# Complete Setup Guide - ETL to PostgreSQL with pgAdmin

## What Was Added to docker-compose.yaml

### 1. PostgreSQL Port Exposure
```yaml
postgres:
  ports:
    - "5432:5432"  # Now accessible from host machine
```

### 2. pgAdmin Container
```yaml
pgadmin:
  image: dpage/pgadmin4:latest
  environment:
    PGADMIN_DEFAULT_EMAIL: admin@admin.com
    PGADMIN_DEFAULT_PASSWORD: admin
  ports:
    - "5050:80"  # Access pgAdmin at http://localhost:5050
```

## Step-by-Step Instructions

### Step 1: Restart Airflow with New Configuration

```powershell
cd c:\Users\khadh\Desktop\ressources_mpi\ci\CI_2\BI\PROJET\airflow

# Stop containers
docker compose down

# Start with new configuration (including pgAdmin)
docker compose up -d

# Verify all containers are running
docker ps
```

You should see these containers:
- `postgres-1` (PostgreSQL database)
- `pgadmin` (pgAdmin web interface)
- `airflow-webserver-1`
- `airflow-scheduler-1`
- `airflow-worker-1`
- `redis-1`

### Step 2: Access pgAdmin

Open your browser and go to:
```
http://localhost:5050
```

**Login credentials:**
- Email: `admin@admin.com`
- Password: `admin`

### Step 3: Add PostgreSQL Server in pgAdmin

Once logged into pgAdmin:

1. **Right-click "Servers"** → **Register** → **Server**

2. **General Tab:**
   - Name: `Airflow PostgreSQL`

3. **Connection Tab:**
   - Host: `postgres` (use container name, NOT localhost)
   - Port: `5432`
   - Maintenance database: `airflow`
   - Username: `airflow`
   - Password: `airflow`
   - Save password: ✓ (check this)

4. Click **Save**

### Step 4: Run Your ETL Script

```powershell
cd c:\Users\khadh\Desktop\ressources_mpi\ci\CI_2\BI\PROJET\airflow\Scripts

# Make sure you have the CSV files here
ls *.csv

# Run the ETL
python et_analysis_and_execution.py
```

### Step 5: View Your Data in pgAdmin

In pgAdmin:

1. Expand: **Servers** → **Airflow PostgreSQL** → **Databases** → **airflow** → **Schemas** → **public** → **Tables**

2. You should see your tables:
   - `cleaned_co2_emissions`
   - `cleaned_electricity_production`
   - `cleaned_oil_production`
   - `cleaned_energy_prod_cons`
   - `cleaned_nymex_gas_prices`

3. **To view data:**
   - Right-click a table → **View/Edit Data** → **First 100 Rows**

4. **To run custom queries:**
   - Click **Tools** → **Query Tool**
   - Write SQL:
   ```sql
   SELECT * FROM cleaned_co2_emissions 
   WHERE entity = 'United States' 
   ORDER BY year DESC 
   LIMIT 10;
   ```

## Alternative: Connect from Your Host Machine

### Using psql Command Line

```powershell
# Install PostgreSQL client tools if not installed
# Then connect:
psql -h localhost -p 5432 -U airflow -d airflow

# Password: airflow

# List tables
\dt

# Query data
SELECT COUNT(*) FROM cleaned_co2_emissions;
SELECT * FROM cleaned_co2_emissions LIMIT 5;

# Exit
\q
```

### Using DBeaver (Free Database Client)

1. Download DBeaver: https://dbeaver.io/download/
2. Create new PostgreSQL connection:
   - Host: `localhost`
   - Port: `5432`
   - Database: `airflow`
   - Username: `airflow`
   - Password: `airflow`

### Using Python

```python
import pandas as pd
from sqlalchemy import create_engine

# Connect
engine = create_engine('postgresql+psycopg2://airflow:airflow@localhost:5432/airflow')

# Query
df = pd.read_sql("SELECT * FROM cleaned_co2_emissions WHERE year >= 2020", engine)
print(df)

# Get table info
tables = pd.read_sql("SELECT tablename FROM pg_tables WHERE schemaname='public'", engine)
print(tables)
```

## Troubleshooting

### Error: "port is already allocated"
```powershell
# Check what's using port 5432 or 5050
netstat -ano | findstr :5432
netstat -ano | findstr :5050

# Change ports in docker-compose.yaml if needed:
# - "5433:5432"  # Use 5433 on host instead
# - "5051:80"    # Use 5051 for pgAdmin instead
```

### Error: "Connection refused" when running ETL
Make sure:
1. Containers are running: `docker ps`
2. PostgreSQL port is exposed in docker-compose.yaml
3. You restarted after editing docker-compose.yaml

### Can't connect to PostgreSQL in pgAdmin
**Important:** When pgAdmin runs inside Docker, use:
- Host: `postgres` (the container name)
- NOT `localhost` or `127.0.0.1`

### Check PostgreSQL is accessible
```powershell
# Test connection from host
docker exec -it postgres-1 psql -U airflow -d airflow -c "SELECT version();"

# This should show PostgreSQL version
```

## Summary of Access Points

| Service | URL/Connection | Credentials |
|---------|---------------|-------------|
| pgAdmin Web | http://localhost:5050 | admin@admin.com / admin |
| PostgreSQL (from host) | localhost:5432 | airflow / airflow |
| PostgreSQL (from pgAdmin) | postgres:5432 | airflow / airflow |
| Airflow Web | http://localhost:8080 | airflow / airflow |

## Next Steps

1. ✅ Added PostgreSQL port exposure
2. ✅ Added pgAdmin container
3. ✅ ETL script connects to PostgreSQL
4. 🔄 Run `docker compose down && docker compose up -d`
5. 🔄 Access pgAdmin at http://localhost:5050
6. 🔄 Run your ETL script
7. 🔄 View your cleaned data in pgAdmin!

## Bonus: Create Airflow Connection for Future DAGs

If you want to use this PostgreSQL in Airflow DAGs:

1. Go to Airflow Web UI: http://localhost:8080
2. Admin → Connections → Add Connection
3. Fill in:
   - Connection Id: `postgres_cleaned_data`
   - Connection Type: `Postgres`
   - Host: `postgres`
   - Schema: `airflow`
   - Login: `airflow`
   - Password: `airflow`
   - Port: `5432`
4. Test and Save

Then in your DAG, use:
```python
from airflow.providers.postgres.hooks.postgres import PostgresHook
hook = PostgresHook(postgres_conn_id='postgres_cleaned_data')
```
