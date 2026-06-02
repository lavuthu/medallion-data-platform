# Medallion Data Platform

> A production-grade, metadata-driven lakehouse using Bronze / Silver / Gold Medallion Architecture on **Azure Databricks** and **Delta Lake**.

![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=flat-square&logo=apache-spark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=flat-square)
![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/CI%2FCD-GitHub%20Actions-2088FF?style=flat-square&logo=github-actions&logoColor=white)

---

## Architecture

```
Raw Sources (API / Files / DB)
        │
        ▼
┌──────────────────┐
│   BRONZE Layer   │  Raw ingestion — Auto Loader, schema-on-read, immutable
│  (Delta Tables)  │  No transformations. Full audit trail.
└──────────────────┘
        │
        ▼
┌──────────────────┐
│   SILVER Layer   │  Cleansed, validated, deduplicated, SCD Type 2
│  (Delta Tables)  │  Data quality checks, schema enforcement
└──────────────────┘
        │
        ▼
┌──────────────────┐
│    GOLD Layer    │  Aggregated, business-ready, feature-store ready
│  (Delta Tables)  │  Optimized for ML, analytics, BI consumption
└──────────────────┘
        │
        ▼
  ML Models / BI / Analytics / Feature Store
```

---

## Features

- **Metadata-driven pipelines** — table configs in JSON/YAML, zero code changes to onboard new sources
- **Schema evolution** — Delta Lake `mergeSchema` + `overwriteSchema` strategies
- **SCD Type 1 & 2** — full historical tracking in Silver layer
- **Data quality** — row-level validation with expectation checks and quarantine tables
- **Spark optimizations** — partition pruning, broadcast joins, Z-ordering, caching, autoscaling
- **CI/CD** — GitHub Actions for automated testing and deployment to Databricks
- **Observability** — pipeline run logging, data quality metrics, alerting hooks

---

## Project Structure

```
medallion-data-platform/
├── configs/
│   ├── pipeline_config.json       # Metadata-driven pipeline definitions
│   └── data_quality_rules.json    # Per-table quality rules
├── src/
│   ├── bronze/
│   │   └── ingest_raw.py          # Auto Loader + batch ingestion
│   ├── silver/
│   │   ├── transform_silver.py    # Cleanse, validate, SCD logic
│   │   └── data_quality.py        # Quality check framework
│   ├── gold/
│   │   └── build_gold.py          # Aggregations, feature prep
│   └── utils/
│       ├── spark_utils.py         # Spark session factory + optimizations
│       ├── delta_utils.py         # Delta Lake helpers (merge, optimize, vacuum)
│       └── logger.py              # Structured logging
├── tests/
│   ├── test_bronze.py
│   ├── test_silver.py
│   └── test_gold.py
├── .github/
│   └── workflows/
│       └── ci_cd.yml              # GitHub Actions CI/CD
├── requirements.txt
└── README.md
```

---

## Quick Start

```bash
git clone https://github.com/lavuthu/medallion-data-platform.git
cd medallion-data-platform
pip install -r requirements.txt

# Configure your pipeline
cp configs/pipeline_config.json.example configs/pipeline_config.json
# Edit pipeline_config.json with your storage paths and table names

# Run Bronze ingestion
python src/bronze/ingest_raw.py --config configs/pipeline_config.json --layer bronze

# Run Silver transformation
python src/silver/transform_silver.py --config configs/pipeline_config.json

# Build Gold aggregations
python src/gold/build_gold.py --config configs/pipeline_config.json
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| Delta Lake over Parquet | ACID transactions, time travel, schema evolution |
| Auto Loader for Bronze | Scalable, exactly-once file ingestion from ADLS/S3 |
| Metadata-driven design | Zero-code onboarding of new sources |
| SCD Type 2 in Silver | Full historical lineage for ML training datasets |
| Z-ordering on Gold | Optimizes common query patterns for BI/ML consumers |
