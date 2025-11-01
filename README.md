# Weather Data Lakehouse

A production-grade data engineering project that extracts, transforms, and analyzes real-time weather data from all 50 US states using modern data stack tools.

## 🎯 Project Overview

This project demonstrates end-to-end data engineering skills by building a fully automated weather data pipeline that:
- Extracts real-time weather observations from NOAA API for all 50 US states + DC
- Processes 200+ observations every 3 hours (~1,600/day, ~50,000/month)
- Implements medallion architecture (Bronze → Silver → Gold)
- Runs in containerized environment with orchestration and testing

**Key Achievement**: Optimized API extraction with parallel processing, reducing runtime from 3 minutes to **20 seconds** (10x improvement).

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     NOAA Weather API                        │
│              (50 States + DC, 8 stations each)              │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
              ┌──────────────────────┐
              │   Python Extractor   │
              │  - Parallel Processing│
              │  - Rate Limiting     │
              │  - Error Handling    │
              └──────────┬───────────┘
                         │
                         ▼
              ┌──────────────────────┐
              │  Airflow Orchestration│
              │   (Every 3 hours)    │
              └──────────┬───────────┘
                         │
                         ▼
         ┌───────────────────────────────┐
         │     BRONZE LAYER (Raw)        │
         │   Parquet Files (~40KB each)  │
         └───────────────┬───────────────┘
                         │
                         ▼
         ┌───────────────────────────────┐
         │     dbt Transformations       │
         │  - Data Cleaning              │
         │  - Unit Conversions           │
         │  - Quality Tests              │
         └───────────────┬───────────────┘
                         │
         ┌───────────────┴───────────────┐
         │                               │
         ▼                               ▼
┌─────────────────┐          ┌─────────────────┐
│  SILVER LAYER   │          │   GOLD LAYER    │
│   (Cleaned)     │          │  (Analytics)    │
│                 │          │                 │
│ - Validated     │          │ - Daily Summaries│
│ - Standardized  │          │ - State Comparisons│
│ - Deduplicated  │          │ - Aggregations  │
└────────┬────────┘          └────────┬────────┘
         │                            │
         └────────────┬───────────────┘
                      ▼
              ┌──────────────┐
              │   DuckDB     │
              │  Analytics   │
              └──────────────┘
                      │
                      ▼
              ┌──────────────┐
              │   Tableau    │
              │  Dashboard   │
              └──────────────┘
```

## 🛠️ Tech Stack

| Category | Technology |
|----------|-----------|
| **Orchestration** | Apache Airflow 2.7.3 |
| **Data Processing** | Python 3.11, Pandas, PyArrow |
| **Transformation** | dbt 1.7.4 (dbt-duckdb) |
| **Data Warehouse** | DuckDB 0.9.2 |
| **Storage Format** | Apache Parquet |
| **Containerization** | Docker, Docker Compose |
| **API Source** | NOAA Weather API |
| **Visualization** | Tableau |

## 📊 Data Pipeline Details

### Extraction Layer
- **Source**: NOAA Weather Service API
- **Coverage**: All 50 US states + DC
- **Frequency**: Every 3 hours (8 runs/day)
- **Volume**: ~200 observations per run
- **Performance**: 
  - Parallel processing with 5 concurrent workers
  - 0.1s rate limiting between API calls
  - ~20 second total extraction time
  - Handles ~400 API calls efficiently

### Transformation Layer (dbt)

**Bronze Layer**: Raw data ingestion
- Read parquet files directly
- Minimal transformation
- Materialized as views

**Silver Layer**: Data cleaning and standardization
- Unit conversions (Celsius to Fahrenheit, km/h to mph, etc.)
- Data validation flags
- Deduplication using MD5 hashing
- Date/time feature extraction
- Quality filters (invalid temperature/humidity removal)

**Gold Layer**: Business-ready analytics
- Daily weather summaries by station
- State-level aggregations for cross-state comparisons
- Statistical metrics (avg, min, max, stddev)
- Data quality metrics

### Data Quality
- 10 automated dbt tests validating:
  - Not null constraints
  - Unique identifiers
  - Referential integrity
  - Data type validation

## 🚀 Quick Start

### Prerequisites
- Docker Desktop installed and running
- 8GB RAM minimum
- 2GB free disk space

### Setup

1. **Clone the repository**
```bash
git clone https://github.com/yourusername/weather-data-lakehouse.git
cd weather-data-lakehouse
```

2. **Create environment file**
```bash
cp .env.example .env
# Edit .env with your configurations (optional)
```

3. **Start the services**
```bash
docker-compose up -d
```

4. **Initialize Airflow** (first time only)
```bash
docker-compose up airflow-init
```

5. **Access Airflow UI**
- URL: http://localhost:8080
- Username: `airflow`
- Password: `airflow`

6. **Trigger the pipeline**
- In Airflow UI, enable and trigger `weather_data_extraction` DAG
- Wait ~20 seconds for extraction to complete
- Trigger `dbt_weather_transformation` DAG to process data

### Verify Installation

```bash
# Check running containers
docker-compose ps

# View extraction logs
docker-compose logs -f airflow-scheduler

# Query the data
docker-compose exec airflow-scheduler python3 -c "
import duckdb
conn = duckdb.connect('/opt/airflow/data/weather_lakehouse.duckdb')
print(conn.execute('SELECT COUNT(*) FROM main_gold.gold_daily_weather_summary').fetchdf())
"
```

## 📁 Project Structure

```
weather-data-lakehouse/
├── airflow/
│   ├── dags/
│   │   ├── weather_extraction_dag.py      # Data extraction orchestration
│   │   └── dbt_transformation_dag.py      # dbt transformation orchestration
│   ├── logs/                              # Airflow execution logs
│   └── requirements.txt                   # Python dependencies
├── dbt_project/
│   ├── models/
│   │   ├── bronze/
│   │   │   └── bronze_weather_observations_raw.sql
│   │   ├── silver/
│   │   │   └── silver_weather_observations.sql
│   │   └── gold/
│   │       ├── gold_daily_weather_summary.sql
│   │       └── gold_state_weather_comparison.sql
│   ├── tests/                             # Data quality tests
│   ├── dbt_project.yml                    # dbt configuration
│   └── profiles.yml                       # DuckDB connection config
├── scripts/
│   └── extractors/
│       └── noaa_weather_extractor.py      # Weather API extraction logic
├── data/
│   ├── bronze/                            # Raw parquet files
│   ├── silver/                            # Cleaned data (in DuckDB)
│   ├── gold/                              # Analytics tables (in DuckDB)
│   └── weather_lakehouse.duckdb           # DuckDB database file
├── docker-compose.yml                     # Container orchestration
├── Dockerfile                             # Custom Airflow image
├── .env                                   # Environment variables
└── README.md                              # This file
```

## 🔄 DAG Workflows

### Weather Data Extraction DAG
**Schedule**: Every 3 hours (`0 */3 * * *`)

1. **Extract Weather Data** - Parallel API calls to NOAA for all 50 states
2. **Validate Extraction** - Check row counts, file size, data quality
3. **Log Completion** - Record successful execution

### dbt Transformation DAG
**Schedule**: Every 3 hours at :15 past (`15 */3 * * *`)

1. **dbt Debug** - Verify database connection
2. **dbt Deps** - Install dependencies
3. **dbt Run** - Execute all models (bronze → silver → gold)
4. **dbt Test** - Run data quality tests
5. **dbt Docs Generate** - Create data documentation

## 📈 Sample Queries

### View latest observations by state
```sql
SELECT 
    state,
    COUNT(*) as observation_count,
    ROUND(AVG(avg_temperature_f), 1) as avg_temp_f,
    ROUND(AVG(avg_humidity_percent), 1) as avg_humidity
FROM main_gold.gold_state_weather_comparison
WHERE observation_date = CURRENT_DATE
GROUP BY state
ORDER BY avg_temp_f DESC;
```

### Temperature trends over time
```sql
SELECT 
    observation_date,
    state,
    avg_temperature_f,
    min_temperature_f,
    max_temperature_f
FROM main_gold.gold_state_weather_comparison
WHERE state IN ('CA', 'NY', 'TX', 'FL')
ORDER BY observation_date DESC, state;
```

### States with highest wind speeds
```sql
SELECT 
    state,
    observation_date,
    max_wind_gust_mph,
    avg_wind_speed_mph
FROM main_gold.gold_state_weather_comparison
WHERE observation_date = CURRENT_DATE
ORDER BY max_wind_gust_mph DESC
LIMIT 10;
```

## 🎓 Key Learning Outcomes

This project demonstrates proficiency in:

- **Data Pipeline Architecture**: Medallion architecture implementation (Bronze/Silver/Gold)
- **Workflow Orchestration**: Airflow DAG design, scheduling, and monitoring
- **Data Transformation**: dbt modeling, testing, and documentation
- **Performance Optimization**: Parallel processing, reducing extraction time by 10x
- **Data Quality**: Automated testing, validation, and monitoring
- **API Integration**: RESTful API consumption with retry logic and rate limiting
- **Containerization**: Docker and Docker Compose for reproducible environments
- **SQL Proficiency**: Complex analytical queries across multiple layers
- **Data Warehousing**: DuckDB for OLAP workloads
- **Best Practices**: Version control, documentation, modular code design

## 🚧 Future Enhancements

- [ ] Add Terraform for infrastructure as code
- [ ] Implement incremental dbt models for efficiency
- [ ] Add data quality monitoring and alerting
- [ ] Create Tableau dashboard with visualizations
- [ ] Add historical data backfill capability
- [ ] Implement CI/CD with GitHub Actions
- [ ] Add more weather data sources (OpenWeatherMap, Weather.com)
- [ ] Create ML models for weather prediction

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🤝 Contributing

This is a portfolio project, but suggestions and feedback are welcome! Feel free to open an issue or submit a pull request.

## 📧 Contact

Stephen Davis - [stephen.m.davis1991@gmail.com](mailto:stephen.m.davis1991@gmail.com)

Project Link: [https://github.com/StephenDavis91/weather-data-lakehouse](https://github.com/StephenDavis91/weather-data-lakehouse)

LinkedIn: [Your LinkedIn Profile](https://www.linkedin.com/in/stephenmdavis/)