# Distributed Weather Data Platform

Production-inspired streaming and batch data platform designed to simulate unreliable real-world sensor ingestion at scale.

---

## Tech Stack

* Apache Airflow
* Apache Spark
* Google Pub/Sub Emulator
* Docker Compose
* Python
* Parquet

---

## Overview

This project simulates a distributed weather sensor platform capable of processing unreliable streaming data under real-world failure conditions.

The system was built to explore production-style data engineering concerns including:

* duplicate and delayed events
* corrupted payloads
* schema evolution
* replay and backfill workflows
* incremental processing
* operational data lifecycle management

The platform combines event streaming, distributed Spark transformations, workflow orchestration, and partitioned analytical storage using a Bronze → Silver → Gold architecture.

The focus is reliability, replayability, and orchestration rather than simple ETL transformations.

---

## Architecture Overview

```text
Sensor Simulation
        ↓
Pub/Sub Messaging
        ↓
Streaming Consumer
        ↓
Bronze Storage
        ↓
Spark Transformations
        ↓
Silver Storage
        ↓
Gold Aggregations

Airflow Orchestration
    ↳ coordinates Spark workflows
```

---

## Architecture Diagram

![Architecture Diagram](images/architecture-diagram.png)

---

## Key Features

* Simulated unreliable sensor streams
* Event-driven ingestion pipeline
* Dead-letter queue handling
* Bronze → Silver → Gold architecture
* Incremental Spark transformations
* Idempotent reprocessing workflows
* Partitioned Parquet storage
* Airflow DAG orchestration
* Fault detection pipelines
* Schema normalization
* Local cloud-style infrastructure using Docker Compose

---

## Pipeline Behavior

### Sensor Simulation

The publisher simulates distributed weather sensors using historical weather data collected from multiple cities worldwide.

Each sensor emits events at configurable intervals and intentionally introduces real-world failure scenarios, including:

* duplicated events
* delayed events
* partial payloads
* corrected records
* corrupted data

The event generation rate can also be accelerated to simulate high-throughput ingestion workloads locally.

---

### Streaming Ingestion

Events are published through a Pub/Sub-based messaging layer and consumed by a dedicated ingestion service.

The consumer writes raw events directly into partitioned storage without unnecessary payload transformations.

Partition routing is derived from Pub/Sub message attributes, allowing the consumer to determine storage destinations without decoding the event payload.

---

### Distributed Processing

Airflow orchestrates a sequence of Spark jobs responsible for:

* raw ingestion enrichment
* schema normalization
* deduplication
* partial data handling
* hourly aggregations
* faulty sensor detection

The normalization layer reconciles multiple schema representations and joins reference city datasets using broadcast joins.

Business-level cleaning assumptions are applied during the Silver layer transformations before generating analytical Gold datasets.

---

### Gold Layer Outputs

The final analytical layer produces:

* hourly city-level weather aggregations
* min/max/average weather metrics
* partial data statistics
* faulty sensor detection datasets

The aggregated results approximate the original hourly weather datasets used to generate the simulated sensor events.

---

## Data Lake Architecture

Data is stored as partitioned Parquet datasets following a medallion architecture pattern.

### Bronze Layer

Raw immutable ingestion layer used for replayability and auditing.

### Silver Layer

Normalized and validated records after schema standardization and deduplication.

### Gold Layer

Aggregated analytical datasets optimized for downstream consumption.

### Partitioning Strategy

```text
/year=YYYY/month=MM/day=DD/hour=HH
```

---

## Reliability & Processing Strategy

The platform was designed around replayability and safe incremental recomputation.

### Replayability

Raw ingestion data is stored immutably, allowing historical reprocessing and recovery workflows.

Parameterized Airflow DAGs support:

* replay execution
* incremental recomputation
* time-window backfills
* delayed event correction

---

### Incremental Processing

Spark jobs process data incrementally using partition-aware loading strategies.

Hourly workflows intentionally recompute recent time windows to compensate for delayed sensor events and eventual consistency scenarios.

This approach avoids full-table recomputation while still supporting late-arriving data corrections.

---

### Small File Handling

The processing layer includes compaction-aware write strategies to mitigate the small-files problem commonly found in distributed analytical storage systems.

Incoming incremental datasets are merged with existing partition data before controlled repartitioning and overwrite operations are applied.

This reduces excessive file fragmentation while preserving incremental update behavior.

---

### Auditability

The pipeline preserves operational lineage metadata throughout processing stages, including:

* source file tracking
* insertion timestamps
* partition metadata
* replayable raw storage

Retention and cleanup workflows are orchestrated separately through Airflow lifecycle management DAGs.

---

## Workflow Orchestration

Apache Airflow coordinates:

* ingestion workflows
* transformation jobs
* aggregation pipelines
* cleanup operations
* replay and backfill execution

The project includes parameterized DAGs and incremental processing workflows.

---

### DAG `update_table_orquestrator`

The `update_table_orquestrator` DAG coordinates the complete transformation lifecycle across Bronze, Silver, and Gold layers.

It orchestrates dependent Spark workflows responsible for:

* raw ingestion enrichment
* schema normalization
* clean dataset generation
* hourly aggregations
* faulty sensor detection

The orchestration layer also supports parameterized replay and backfill execution.

The workflow intentionally separates high-frequency ingestion updates from heavier hourly aggregation workloads.

---

#### DAG Run Behavior

The orchestration DAG executes every 15 minutes while selectively triggering hourly processing stages only when required.

This reduces unnecessary recomputation while still allowing eventual consistency corrections for delayed events.

![DAG Runs](images/update_table_orquestrator-runs.png)

---

#### DAG Dependency Graph

![DAG Graph](images/update_table_orquestrator-run-graph.png)

---

## Infrastructure

The platform runs entirely through Docker Compose and simulates a distributed data environment locally.

The infrastructure includes:

* Pub/Sub emulator for event streaming
* Airflow services for orchestration
* Spark runtime for distributed processing
* PostgreSQL metadata database
* Publisher and consumer ingestion services
* Local partitioned data lake storage

Spark execution is intentionally embedded within the Airflow environment to simplify orchestration, reproducibility, and local development workflows.

While simplified compared to production deployments, this approach keeps the complete platform self-contained and reproducible using a single local environment.

---

## Project Structure

```text
airflow/
├── dags/                  Workflow orchestration
├── spark_jobs/            Spark transformation jobs
└── spark_jobs_test/       Spark processing tests

sensor_data_publisher/
└── Simulated weather sensor event generation

sensor_data_consumer/
└── Streaming ingestion and partitioned storage writer

pubsub_init/
└── Pub/Sub topic and subscription bootstrap

data/
├── raw ingestion storage
├── medallion tables
└── generated analytical datasets
```

---

## Running the Project

The entire platform runs locally using containerized infrastructure and cloud service emulators.

### Start the Platform

```bash
docker compose up --build
```

This starts the complete local environment, including:

* Pub/Sub emulator
* Airflow services
* Spark processing environment
* PostgreSQL metadata database
* Sensor publishers
* Streaming consumers

The sensor simulator continuously publishes weather events while Airflow orchestrates Spark jobs that process and transform the generated datasets.

---

### Run Tests

```bash
docker compose up airflow-jupyter --build

docker compose exec airflow-jupyter pytest
```

The `airflow-jupyter` service is intended for development workflows and interactive experimentation.

It runs inside the same environment used for orchestration and Spark execution, allowing direct interaction with the platform infrastructure during development.

To interact with Jupyter:

- connect Kernel to Jupyter server at `http://localhost:8888`
- open `dev.ipynb`

A basic Spark session example is already provided.

The test suite primarily validates:

- Spark transformation correctness
- incremental processing behavior
- deduplication logic
- schema normalization workflows

---

## Limitations

* Runs locally using Docker Compose
* Designed for demonstration purposes rather than production deployment
* Uses emulated cloud infrastructure instead of managed cloud services
* Spark execution is intentionally embedded within the Airflow environment to simplify orchestration and local reproducibility
* Storage uses the local filesystem instead of distributed object storage
* Security, distributed execution, and multi-node scalability are intentionally simplified

---

## License

This project is licensed under the **MIT License**.
See the `LICENSE` file for details.

---

## Author

Developed by **Alexandre** as part of a portfolio focused on distributed systems and data engineering.

This project was designed to explore production-inspired data platform architecture, orchestration workflows, replayability strategies, and resilient batch processing patterns.
