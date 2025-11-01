# Setup Guide

Complete setup instructions for the Weather Data Lakehouse project.

## Prerequisites

### Required Software
- **Docker Desktop** (latest version)
  - Download: https://www.docker.com/products/docker-desktop
  - Requires: Windows 10/11 Pro/Enterprise or macOS
- **Git** (for cloning the repository)
- **8GB RAM minimum** (16GB recommended)
- **10GB free disk space**

### System Requirements
- **Windows**: Windows 10/11 with WSL 2 enabled
- **macOS**: macOS 10.15 or later
- **Linux**: Any modern distribution with Docker support

## Installation Steps

### 1. Clone the Repository

```bash
git clone https://github.com/yourusername/weather-data-lakehouse.git
cd weather-data-lakehouse
```

### 2. Create Environment File

```bash
# Copy the example environment file
cp .env.example .env

# (Optional) Edit .env file to customize settings
# The defaults work fine for local development
```

### 3. Create Required Directories

The project structure should look like this:
```
weather-data-lakehouse/
├── airflow/
│   ├── dags/
│   ├── logs/
│   └── requirements.txt
├── dbt_project/
│   └── models/
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── scripts/
│   └── extractors/
├── docker-compose.yml
├── Dockerfile
└── .env
```

If any directories are missing, create them:
```bash
mkdir -p airflow/logs data/bronze data/silver data/gold
```

### 4. Start Docker Desktop

Ensure Docker Desktop is running:
- **Windows/Mac**: Check system tray for Docker icon
- **Status**: Should show "Docker Desktop is running"

Verify Docker is working:
```bash
docker --version
docker ps
```

### 5. Build and Initialize

```bash
# Initialize Airflow (first time only)
docker-compose up airflow-init

# Wait for "airflow-init exited with code 0"
# This creates the Airflow database and admin user
```

### 6. Start All Services

```bash
# Start all containers in detached mode
docker-compose up -d

# Wait 30-60 seconds for services to fully start
```

Verify all services are running:
```bash
docker-compose ps
```

You should see:
- `postgres` - Up
- `airflow-webserver` - Up (healthy)
- `airflow-scheduler` - Up (healthy)

### 7. Access Airflow UI

Open your browser and navigate to:
- **URL**: http://localhost:8080
- **Username**: `airflow`
- **Password**: `airflow`

You should see the Airflow dashboard with two DAGs:
- `weather_data_extraction`
- `dbt_weather_transformation`

### 8. Run Your First Pipeline

#### Option A: Manual Trigger (Recommended for First Run)

1. In Airflow UI, find `weather_data_extraction` DAG
2. Click the **▶️ play button** on the right
3. Click on the DAG name to view progress
4. Wait ~20-30 seconds for completion (all tasks should be green)
5. Trigger `dbt_weather_transformation` DAG
6. Wait ~5-10 seconds for completion

#### Option B: Enable Automatic Scheduling

1. Toggle the switch next to each DAG name to "On"
2. DAGs will run automatically:
   - Extraction: Every 3 hours (00:00, 03:00, 06:00, etc.)
   - Transformation: Every 3 hours at :15 past (00:15, 03:15, 06:15, etc.)

### 9. Verify Data Was Created

Check that parquet files were created:
```bash
# Windows
dir data\bronze\

# Mac/Linux
ls -lh data/bronze/
```

You should see files like:
```
weather_observations_all_states_20241028_150000.parquet
```

Check that DuckDB database was created:
```bash
# Windows
dir data\

# Mac/Linux
ls -lh data/
```

You should see:
```
weather_lakehouse.duckdb
```

### 10. Query Your Data

```bash
docker-compose exec airflow-scheduler python3 -c "
import duckdb
conn = duckdb.connect('/opt/airflow/data/weather_lakehouse.duckdb')
print('\n=== Tables Created ===')
print(conn.execute('SHOW ALL TABLES').fetchdf())
print('\n=== Sample Gold Data ===')
print(conn.execute('SELECT * FROM main_gold.gold_state_weather_comparison LIMIT 5').fetchdf())
"
```

## Troubleshooting

### Docker Desktop Not Starting
**Problem**: "Docker Desktop starting..." forever

**Solutions**:
1. Restart Docker Desktop
2. Enable WSL 2 (Windows):
   ```powershell
   wsl --install
   wsl --set-default-version 2
   ```
3. Enable virtualization in BIOS
4. Check Docker Desktop logs: Settings → Troubleshoot → View Logs

### Port 8080 Already in Use
**Problem**: "Port 8080 is already allocated"

**Solutions**:
1. Stop conflicting service using port 8080
2. Change port in `docker-compose.yml`:
   ```yaml
   airflow-webserver:
     ports:
       - "8081:8080"  # Change 8080 to 8081
   ```

### DAG Not Appearing in Airflow UI
**Problem**: DAG files not visible

**Solutions**:
1. Check file is in correct location: `airflow/dags/`
2. Check for Python syntax errors in DAG file
3. Restart scheduler:
   ```bash
   docker-compose restart airflow-scheduler
   ```
4. Check scheduler logs:
   ```bash
   docker-compose logs -f airflow-scheduler
   ```

### No Data Extracted
**Problem**: DAG runs but no parquet files created

**Solutions**:
1. Check DAG logs in Airflow UI (click task → Log button)
2. Verify internet connection (needs access to api.weather.gov)
3. Check NOAA API status: https://www.weather.gov/
4. Increase retry delay in extractor

### dbt Tests Failing
**Problem**: dbt test task fails

**Solutions**:
1. Ensure extraction DAG completed first
2. Check DuckDB file exists in `data/` directory
3. Run dbt manually to see detailed errors:
   ```bash
   docker-compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt_project && dbt test --profiles-dir /opt/airflow/dbt_project"
   ```

### Out of Memory
**Problem**: Docker containers crashing

**Solutions**:
1. Increase Docker Desktop memory allocation:
   - Settings → Resources → Memory → 8GB minimum
2. Close other applications
3. Restart Docker Desktop

### Permission Errors (Linux)
**Problem**: "Permission denied" errors

**Solutions**:
```bash
# Set AIRFLOW_UID in .env file
echo "AIRFLOW_UID=$(id -u)" >> .env

# Fix permissions
sudo chown -R $USER:$USER airflow/ data/ dbt_project/

# Restart
docker-compose down
docker-compose up -d
```

## Stopping the Project

### Temporary Stop (preserves data)
```bash
docker-compose down
```

### Complete Cleanup (deletes everything)
```bash
# Stop and remove containers, volumes, and data
docker-compose down -v
rm -rf data/* airflow/logs/*

# To restart from scratch, run setup steps again
```

## Daily Workflow

### Starting Your Day
```bash
cd weather-data-lakehouse
docker-compose up -d
# Wait 30 seconds
# Open http://localhost:8080
```

### Ending Your Day
```bash
docker-compose down
```

### Making Changes to DAGs
1. Edit DAG file in `airflow/dags/`
2. Save the file
3. Wait ~30 seconds for Airflow to detect changes
4. Refresh Airflow UI
5. (Optional) Restart scheduler for immediate pickup:
   ```bash
   docker-compose restart airflow-scheduler
   ```

### Making Changes to dbt Models
1. Edit model file in `dbt_project/models/`
2. Save the file
3. Run dbt manually or trigger the DAG:
   ```bash
   docker-compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt_project && dbt run --profiles-dir /opt/airflow/dbt_project"
   ```

## Next Steps

After successful setup:
1. ✅ Let the pipeline run for a few days to accumulate data
2. ✅ Explore the data using SQL queries
3. ✅ Connect Tableau to visualize the data
4. ✅ Customize the DAGs for your needs
5. ✅ Add to your GitHub portfolio
6. ✅ Update README with your contact information

## Getting Help

- Check logs: `docker-compose logs -f [service_name]`
- View Airflow task logs in the UI
- Verify container status: `docker-compose ps`
- Check dbt documentation: `dbt docs generate && dbt docs serve`

## Additional Resources

- [Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [NOAA API Documentation](https://www.weather.gov/documentation/services-web-api)