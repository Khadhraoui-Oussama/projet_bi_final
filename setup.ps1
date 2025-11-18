# Setup script for Energy Data ETL Pipeline (Windows PowerShell)
# This script initializes the Airflow environment and creates necessary connections

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Energy Data ETL Pipeline - Setup" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Check if Docker is running
Write-Host "Checking Docker..." -NoNewline
try {
    docker info | Out-Null
    Write-Host " ✓ Docker is running" -ForegroundColor Green
} catch {
    Write-Host " ✗ Docker is not running. Please start Docker Desktop." -ForegroundColor Red
    exit 1
}
Write-Host ""

# Check if docker-compose file exists
if (-not (Test-Path "docker-compose.yaml")) {
    Write-Host "✗ docker-compose.yaml not found. Are you in the correct directory?" -ForegroundColor Red
    exit 1
}

# Start Docker containers
Write-Host "Starting Docker containers..." -ForegroundColor Yellow
Write-Host "This may take 2-3 minutes on first run..." -ForegroundColor Yellow
docker-compose up -d

Write-Host ""
Write-Host "Waiting for services to initialize (60 seconds)..." -ForegroundColor Yellow
Start-Sleep -Seconds 60
Write-Host ""

# Check container status
Write-Host "Checking container health..." -ForegroundColor Yellow
$containers = @(
    "airflow-postgres-1",
    "airflow-redis-1", 
    "airflow-airflow-webserver-1",
    "airflow-airflow-scheduler-1",
    "airflow-pgadmin-1"
)

foreach ($container in $containers) {
    $running = docker ps --format "{{.Names}}" | Select-String -Pattern "^$container$"
    if ($running) {
        Write-Host "✓ $container is running" -ForegroundColor Green
    } else {
        Write-Host "✗ $container is not running" -ForegroundColor Red
        Write-Host "  Run 'docker-compose logs $container' to see errors" -ForegroundColor Yellow
    }
}

Write-Host ""
Write-Host "Creating Airflow PostgreSQL connection..." -ForegroundColor Yellow

# Wait a bit more for scheduler to be fully ready
Start-Sleep -Seconds 5

# Create the PostgreSQL connection
try {
    docker exec airflow-airflow-scheduler-1 airflow connections add 'postgres_energy_data' --conn-type 'postgres' --conn-host 'postgres' --conn-schema 'airflow' --conn-login 'airflow' --conn-password 'airflow' --conn-port 5432 2>$null
} catch {
    Write-Host "⚠ Connection already exists or scheduler not ready yet" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Verifying connection..." -ForegroundColor Yellow
Start-Sleep -Seconds 2

$connectionCheck = docker exec airflow-airflow-scheduler-1 airflow connections list 2>$null | Select-String "postgres_energy_data"
if ($connectionCheck) {
    Write-Host "✓ Connection created successfully" -ForegroundColor Green
} else {
    Write-Host "⚠ Connection verification failed - you may need to create it manually" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Setup Complete!" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Access your services at:" -ForegroundColor White
Write-Host ""
Write-Host "  🌐 Airflow UI:  " -NoNewline -ForegroundColor White
Write-Host "http://localhost:8080" -ForegroundColor Cyan
Write-Host "     Username: " -NoNewline -ForegroundColor White
Write-Host "airflow" -ForegroundColor Yellow
Write-Host "     Password: " -NoNewline -ForegroundColor White
Write-Host "airflow" -ForegroundColor Yellow
Write-Host ""
Write-Host "  🗄️  pgAdmin:    " -NoNewline -ForegroundColor White
Write-Host "http://localhost:5050" -ForegroundColor Cyan
Write-Host "     Email:    " -NoNewline -ForegroundColor White
Write-Host "admin@admin.com" -ForegroundColor Yellow
Write-Host "     Password: " -NoNewline -ForegroundColor White
Write-Host "admin" -ForegroundColor Yellow
Write-Host ""
Write-Host "     To connect pgAdmin to PostgreSQL:" -ForegroundColor White
Write-Host "     - Host: " -NoNewline -ForegroundColor White
Write-Host "postgres " -NoNewline -ForegroundColor Yellow
Write-Host "(NOT localhost)" -ForegroundColor Red
Write-Host "     - Port: 5432" -ForegroundColor White
Write-Host "     - Database: airflow" -ForegroundColor White
Write-Host "     - Username: airflow" -ForegroundColor White
Write-Host "     - Password: airflow" -ForegroundColor White
Write-Host ""
Write-Host "Next Steps:" -ForegroundColor Green
Write-Host "1. Go to http://localhost:8080" -ForegroundColor White
Write-Host "2. Find 'energy_data_etl_pipeline' DAG" -ForegroundColor White
Write-Host "3. Click the ▶️ button to trigger the pipeline" -ForegroundColor White
Write-Host "4. View results in pgAdmin after pipeline completes" -ForegroundColor White
Write-Host ""
Write-Host "To trigger the DAG from command line:" -ForegroundColor Cyan
Write-Host "  docker exec airflow-airflow-scheduler-1 airflow dags trigger energy_data_etl_pipeline" -ForegroundColor Yellow
Write-Host ""
Write-Host "To view logs:" -ForegroundColor Cyan
Write-Host "  docker-compose logs -f" -ForegroundColor Yellow
Write-Host ""
Write-Host "To stop all services:" -ForegroundColor Cyan
Write-Host "  docker-compose down" -ForegroundColor Yellow
Write-Host ""
