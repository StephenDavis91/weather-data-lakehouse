# Architecture Documentation

## System Overview

The Weather Data Lakehouse implements a modern data engineering architecture using the medallion pattern (Bronze/Silver/Gold) with orchestration, transformation, and analytics capabilities.

## Components

### 1. Data Sources
- **NOAA Weather API**: Real-time weather observations
  - Coverage: All 50 US states + DC
  - Frequency: On-demand via HTTP REST API
  - Data Points: Temperature, humidity, wind, pressure, precipitation

### 2. Extraction Layer
**Technology**: Python 3.11 with requests library

**Key Features**:
- Parallel processing using ThreadPoolExecutor (5 concurrent workers)
- Rate limiting (0.1s delay between requests)
- Retry logic with exponential backoff
- Error handling and logging
- ~400 API calls per run completed in ~20 seconds

**Implementation**: `scripts/extractors/noaa_weather_extractor.py`

### 3. Orchestration Layer
**Technology**: Apache Airflow 2.7.3

**DAGs**:

#### weather_data_extraction
- **Schedule**: Every 3 hours (`0 */3 * * *`)
- **Tasks**:
  1. Extract weather data (parallel API calls)
  2. Validate extraction (row counts, file integrity)
  3. Log completion
- **Runtime**: ~20-30 seconds
- **Output**: Parquet files in bronze layer

#### dbt_weather_transformation
- **Schedule**: Every 3 hours at :15 past (`15 */3 * * *`)
- **Tasks**:
  1. dbt debug (connection test)
  2. dbt deps (install dependencies)
  3. dbt run (execute transformations)
  4. dbt test (data quality validation)
  5. dbt docs generate (documentation)
- **Runtime**: ~5-10 seconds
- **Output**: Tables in DuckDB

### 4. Storage Layer

#### Bronze Layer (Raw Zone)
- **Format**: Apache Parquet
- **Location**: `data/bronze/`
- **Schema**: Exact API response structure
- **Retention**: All historical files
- **Purpose**: Immutable source of truth

#### Silver Layer (Cleaned Zone)
- **Format**: DuckDB table
- **Schema**: `main_silver.silver_weather_observations`
- **Transformations**:
  - Unit conversions (C to F, km/h to mph, etc.)
  - Data type casting
  - Validation flags
  - Deduplication (MD5 hash)
  - Feature engineering (hour, day of week)
- **Purpose**: Analytics-ready cleaned data

#### Gold Layer (Curated Zone)
- **Format**: DuckDB tables
- **Schemas**:
  - `main_gold.gold_daily_weather_summary` - Station-level daily aggregations
  - `main_gold.gold_state_weather_comparison` - State-level comparisons
- **Aggregations**:
  - Temperature statistics (avg, min, max, stddev)
  - Humidity metrics
  - Wind speed summaries
  - Precipitation totals
- **Purpose**: Business intelligence and reporting

### 5. Transformation Layer
**Technology**: dbt 1.7.4 with dbt-duckdb adapter

**Models**:
```
models/
├── bronze/
│   └── bronze_weather_observations_raw.sql    # View reading parquet files
├── silver/
│   └── silver_weather_observations.sql        # Cleaned & standardized
└── gold/
    ├── gold_daily_weather_summary.sql         # Daily station summaries
    └── gold_state_weather_comparison.sql      # State-level aggregations
```

**Features**:
- Incremental processing capability
- Automated testing (10 tests)
- Automatic documentation generation
- Version-controlled transformations
- Dependency management

### 6. Analytics Layer
**Technology**: DuckDB 0.9.2

**Capabilities**:
- OLAP query performance
- Parquet file reading
- In-memory or persistent database
- SQL interface
- Column-oriented storage

### 7. Containerization
**Technology**: Docker, Docker Compose

**Services**:
- `postgres`: Airflow metadata database
- `airflow-webserver`: Web UI (port 8080)
- `airflow-scheduler`: DAG execution engine
- `airflow-init`: One-time setup

**Volumes**:
- `./airflow/dags` → Container DAGs
- `./data` → Container data directory
- `./dbt_project` → Container dbt project
- `./scripts` → Container Python scripts

## Data Flow

```
1. NOAA API (External)
   ↓ (HTTP REST calls, parallel)
2. Python Extractor (scripts/extractors/)
   ↓ (Save as Parquet)
3. Bronze Layer (data/bronze/*.parquet)
   ↓ (dbt reads parquet)
4. Silver Layer (DuckDB table, cleaned)
   ↓ (dbt aggregations)
5. Gold Layer (DuckDB tables, analytics)
   ↓ (SQL queries)
6. Tableau / Business Intelligence
```

## Performance Characteristics

| Metric | Value |
|--------|-------|
| Extraction Time | ~20 seconds |
| Transformation Time | ~5 seconds |
| Total Pipeline Runtime | ~30 seconds |
| Data Volume per Run | ~200 observations |
| Daily Data Volume | ~1,600 observations |
| Monthly Data Volume | ~50,000 observations |
| Storage per Run | ~40KB (parquet) |
| Storage per Month | ~5MB (parquet + DuckDB) |

## Scalability Considerations

### Current Scale
- 51 states/territories
- 8 stations per state
- ~400 API calls per run
- 8 runs per day

### Potential Bottlenecks
1. **API Rate Limits**: NOAA has no official limit, but parallel processing helps
2. **Storage**: Minimal - parquet compression is efficient
3. **Compute**: DuckDB handles current scale easily
4. **Network**: Parallel processing mitigates network latency

### Scaling Strategies
1. **More frequent pulls**: Reduce interval to hourly (24x/day)
2. **More stations**: Increase from 8 to 15+ per state
3. **Historical backfill**: Pull historical data via NOAA archives
4. **Additional sources**: Add OpenWeatherMap, Weather.com APIs
5. **Geographic expansion**: Add international weather stations

## Monitoring & Observability

### Current Monitoring
- Airflow UI: DAG run status, task logs, execution times
- dbt test results: Data quality validation
- Extraction logs: API success/failure rates
- File system: Bronze layer file counts and sizes

### Potential Enhancements
- Prometheus metrics export
- Grafana dashboards
- Alerting on DAG failures
- Data quality score tracking
- SLA monitoring

## Security Considerations

### Current Implementation
- Local development environment
- Default Airflow credentials
- No external exposure
- Docker network isolation

### Production Recommendations
- Change default Airflow credentials
- Use secrets management (AWS Secrets Manager, HashiCorp Vault)
- Enable Airflow RBAC
- HTTPS/TLS for Airflow webserver
- Network policies and firewalls
- API key rotation
- Audit logging

## Disaster Recovery

### Backup Strategy
- Bronze layer (parquet): Immutable source of truth
- Git repository: All code and configurations
- DuckDB file: Can be regenerated from bronze layer

### Recovery Procedures
1. **Data loss**: Rerun dbt from bronze layer parquet files
2. **Container failure**: `docker-compose up` restarts services
3. **Code rollback**: Git revert to previous commit
4. **Full rebuild**: Delete data/, rerun extraction DAG

## Cost Analysis (Hypothetical Cloud Deployment)

| Resource | AWS Service | Monthly Cost Estimate |
|----------|-------------|---------------------|
| Compute | ECS Fargate (2 vCPU, 4GB) | ~$50 |
| Storage | S3 Standard (10GB) | ~$0.23 |
| Database | RDS PostgreSQL (small) | ~$15 |
| Orchestration | Managed Airflow (MWAA) | ~$300 |
| **Total** | | **~$365/month** |

*Note: Using open-source Airflow on EC2 could reduce costs to ~$100/month*

## Technology Alternatives

| Current | Alternative | Trade-off |
|---------|-------------|-----------|
| DuckDB | Snowflake | DuckDB is free, Snowflake offers more features |
| Parquet | Delta Lake | Parquet is simpler, Delta offers ACID transactions |
| Airflow | Prefect | Airflow is industry standard, Prefect is more modern |
| Docker | Kubernetes | Docker is simpler, K8s offers better orchestration |
| Python | Spark | Python is simpler, Spark handles bigger data |