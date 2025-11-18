# 🚀 QUICK START GUIDE

Get the Energy Data ETL Pipeline running in 5 minutes!

## Prerequisites
- Docker Desktop installed and running
- Git installed (to clone the repo)

## Step 1: Clone & Navigate
```bash
git clone https://github.com/Khadhraoui-Oussama/projet_bi_final.git
cd airflow
```

## Step 2: Run Setup Script

### On Windows (PowerShell):
```powershell
.\setup.ps1
```

### On Linux/Mac:
```bash
chmod +x setup.sh
./setup.sh
```

### Or Manually:
```bash
# Start services
docker-compose up -d

# Wait 60 seconds for initialization
# Then create the connection:
docker exec airflow-airflow-scheduler-1 airflow connections add 'postgres_energy_data' \
  --conn-type 'postgres' \
  --conn-host 'postgres' \
  --conn-schema 'airflow' \
  --conn-login 'airflow' \
  --conn-password 'airflow' \
  --conn-port 5432
```

## Step 3: Access Airflow
1. Open http://localhost:8080
2. Login: `airflow` / `airflow`
3. Find `energy_data_etl_pipeline`
4. Click ▶️ to run

## Step 4: View Results in pgAdmin
1. Open http://localhost:5050
2. Login: `admin@admin.com` / `admin`
3. Register server:
   - Name: `Airflow PostgreSQL`
   - Host: **`postgres`** ⚠️ (NOT localhost)
   - Port: `5432`
   - Database: `airflow`
   - Username: `airflow`
   - Password: `airflow`
4. Navigate to: Servers → Airflow PostgreSQL → Databases → airflow → Schemas → public → Tables

## That's It! 🎉

You should see 4 tables with cleaned data:
- `cleaned_co2_emissions` (29K rows)
- `cleaned_electricity_production` (7K rows)
- `cleaned_energy_prod_cons` (1K rows)
- `cleaned_oil_production` (750 rows)

## Troubleshooting

**DAG not appearing?**
```bash
docker restart airflow-airflow-scheduler-1
```

**No tables in database?**
```bash
# Trigger DAG manually
docker exec airflow-airflow-scheduler-1 airflow dags trigger energy_data_etl_pipeline

# Wait 30 seconds and check tables
docker exec airflow-postgres-1 psql -U airflow -d airflow -c "\dt"
```

**Ports in use?**
Edit `docker-compose.yaml` and change port mappings.

For more details, see [README.md](README.md)
