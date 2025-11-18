#!/bin/bash
# Script to create PostgreSQL connection in Airflow

echo "Creating PostgreSQL connection in Airflow..."

docker exec -it airflow-airflow-scheduler-1 airflow connections delete 'postgres_energy_data' 2>/dev/null || true

docker exec -it airflow-airflow-scheduler-1 airflow connections add 'postgres_energy_data' \
    --conn-type 'postgres' \
    --conn-host 'postgres' \
    --conn-schema 'airflow' \
    --conn-login 'airflow' \
    --conn-password 'airflow' \
    --conn-port 5432

echo "✓ Connection 'postgres_energy_data' created successfully!"
echo ""
echo "You can also create it via Airflow UI:"
echo "1. Go to http://localhost:8080"
echo "2. Admin → Connections → Add Connection"
echo "3. Fill in:"
echo "   - Connection Id: postgres_energy_data"
echo "   - Connection Type: Postgres"
echo "   - Host: postgres"
echo "   - Schema: airflow"
echo "   - Login: airflow"
echo "   - Password: airflow"
echo "   - Port: 5432"
