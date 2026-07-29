# End-to-End Analytics Pipeline (CDC \& SCD Type 2)

An enterprise-grade DWH/ELT analytical pipeline built to simulate real-time data ingestion, deduplication, and historical tracking (SCD Type 2) from an OLTP source into an OLAP data warehouse.

## Architecture \& Tech Stack

* **PostgreSQL (OLTP):** Source database handling transactional data ('orders') and user profiles ('users').
* **ClickHouse (OLAP):** High-performance analytical DWH using the 'ReplacingMergeTree' engine for automated background data deduplication.
* **Apache Airflow:** Workflow orchestrator running incremental batch ELT pipelines and handling SCD Type 2 (Slowly Changing Dimensions) logic to track user relocation history.
* **Python Generator:** Background script simulating live user transactions and location updates across Canadian cities.
* **Docker \& Docker Compose:** Containerized environment ensuring isolated deployment.

## Key Data Engineering Patterns Implemented

1. **Incremental Data Load (CDC):** Ingests only newly created or updated transactions based on high-watermark timestamp tracking.
2. **SCD Type 2 (Slowly Changing Dimensions):** Preserves full historical profile changes ('valid\_from', 'valid\_to', 'is\_current' flags) when users change locations.
3. **Engine-Level Deduplication:** Leverages ClickHouse 'ReplacingMergeTree' and 'FINAL' queries to eliminate redundant processing during high-volume ingestion.

## Quick Start

1. Clone the repository:

git clone https://github.com/ivanmymrikovdev-bit/de-cdc-pipeline.git

