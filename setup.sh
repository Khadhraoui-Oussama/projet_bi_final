#!/bin/bash
# Setup script for Energy Data ETL Pipeline
# This script initializes the Airflow environment and creates necessary connections

set -e  # Exit on error

echo "=========================================="
echo "Energy Data ETL Pipeline - Setup"
echo "=========================================="
echo ""

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if Docker is running
echo "Checking Docker..."
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}✗ Docker is not running. Please start Docker Desktop.${NC}"
    exit 1
fi
echo -e "${GREEN}✓ Docker is running${NC}"
echo ""

# Check if docker-compose file exists
if [ ! -f "docker-compose.yaml" ]; then
    echo -e "${RED}✗ docker-compose.yaml not found. Are you in the correct directory?${NC}"
    exit 1
fi

# Start Docker containers
echo "Starting Docker containers..."
echo "This may take 2-3 minutes on first run..."
docker-compose up -d

echo ""
echo "Waiting for services to initialize (60 seconds)..."
for i in {60..1}; do
    printf "\rTime remaining: %02d seconds" $i
    sleep 1
done
echo -e "\n"

# Check container status
echo "Checking container health..."
CONTAINERS=("airflow-postgres-1" "airflow-redis-1" "airflow-airflow-webserver-1" "airflow-airflow-scheduler-1" "airflow-pgadmin-1")

for container in "${CONTAINERS[@]}"; do
    if docker ps --format '{{.Names}}' | grep -q "^${container}$"; then
        echo -e "${GREEN}✓ $container is running${NC}"
    else
        echo -e "${RED}✗ $container is not running${NC}"
        echo "Run 'docker-compose logs $container' to see errors"
    fi
done

echo ""
echo "Creating Airflow PostgreSQL connection..."

# Wait a bit more for scheduler to be fully ready
sleep 5

# Create the PostgreSQL connection
docker exec airflow-airflow-scheduler-1 airflow connections add 'postgres_energy_data' \
    --conn-type 'postgres' \
    --conn-host 'postgres' \
    --conn-schema 'airflow' \
    --conn-login 'airflow' \
    --conn-password 'airflow' \
    --conn-port 5432 2>/dev/null || echo -e "${YELLOW}Connection already exists or scheduler not ready yet${NC}"

echo ""
echo "Verifying connection..."
sleep 2
docker exec airflow-airflow-scheduler-1 airflow connections list | grep postgres_energy_data && echo -e "${GREEN}✓ Connection created successfully${NC}" || echo -e "${YELLOW}⚠ Connection verification failed - you may need to create it manually${NC}"

echo ""
echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo ""
echo "Access your services at:"
echo ""
echo "  🌐 Airflow UI:  http://localhost:8080"
echo "     Username: airflow"
echo "     Password: airflow"
echo ""
echo "  🗄️  pgAdmin:    http://localhost:5050"
echo "     Email:    admin@admin.com"
echo "     Password: admin"
echo ""
echo "     To connect pgAdmin to PostgreSQL:"
echo "     - Host: postgres (NOT localhost)"
echo "     - Port: 5432"
echo "     - Database: airflow"
echo "     - Username: airflow"
echo "     - Password: airflow"
echo ""
echo "Next Steps:"
echo "1. Go to http://localhost:8080"
echo "2. Find 'energy_data_etl_pipeline' DAG"
echo "3. Click the ▶️ button to trigger the pipeline"
echo "4. View results in pgAdmin after pipeline completes"
echo ""
echo "To trigger the DAG from command line:"
echo "  docker exec airflow-airflow-scheduler-1 airflow dags trigger energy_data_etl_pipeline"
echo ""
echo "To view logs:"
echo "  docker-compose logs -f"
echo ""
echo "To stop all services:"
echo "  docker-compose down"
echo ""
