# DataStream Pipeline Framework

A distributed data processing pipeline framework for real-time analytics and ETL operations.

## Overview

DataStream is a Python-based framework designed for building scalable data pipelines that can:
- Ingest data from multiple sources (Kafka, S3, databases)
- Transform and process streaming data
- Apply complex aggregations and windowing operations
- Output to various sinks with exactly-once semantics

## Architecture

```
┌─────────────┐    ┌──────────────┐    ┌─────────────┐
│   Sources   │───>│  Processors  │───>│    Sinks    │
└─────────────┘    └──────────────┘    └─────────────┘
       │                   │                   │
       v                   v                   v
┌─────────────┐    ┌──────────────┐    ┌─────────────┐
│  Kafka      │    │  Transform   │    │  DataLake   │
│  S3         │    │  Aggregate   │    │  Warehouse  │
│  PostgreSQL │    │  Filter      │    │  Kafka      │
└─────────────┘    └──────────────┘    └─────────────┘
```

## Features

- **Modular Pipeline Design**: Compose pipelines from reusable components
- **Schema Evolution**: Automatic schema detection and migration
- **Checkpointing**: Fault-tolerant processing with state recovery
- **Metrics & Monitoring**: Built-in observability with Prometheus integration
- **Dynamic Scaling**: Auto-scaling based on throughput metrics

## Installation

```bash
pip install -e .
```

## Quick Start

```python
from datastream import Pipeline, KafkaSource, ParquetSink

pipeline = Pipeline(name="user_events")
pipeline.add_source(KafkaSource(topic="events", brokers=["localhost:9092"]))
pipeline.add_processor(lambda x: {"user_id": x["uid"], "event": x["type"]})
pipeline.add_sink(ParquetSink(path="/data/output"))
pipeline.run()
```

## Project Structure

```
data_eng_base/
├── src/
│   ├── __init__.py
│   ├── pipeline.py        # Core pipeline orchestration
│   ├── sources/           # Data source connectors
│   │   ├── __init__.py
│   │   ├── kafka.py
│   │   ├── s3.py
│   │   └── postgres.py
│   ├── processors/        # Data transformation logic
│   │   ├── __init__.py
│   │   ├── transform.py
│   │   ├── aggregate.py
│   │   └── window.py
│   ├── sinks/             # Data output connectors
│   │   ├── __init__.py
│   │   ├── parquet.py
│   │   ├── warehouse.py
│   │   └── kafka.py
│   ├── schema/            # Schema management
│   │   ├── __init__.py
│   │   ├── registry.py
│   │   └── evolution.py
│   └── checkpoint/        # State management
│       ├── __init__.py
│       └── store.py
├── config/
│   ├── default.yaml       # Default configuration
│   └── schemas/           # Schema definitions
├── tests/                 # Test suite
├── scripts/               # Utility scripts
├── data/                  # Sample data files
├── pyproject.toml
└── README.md
```

## Configuration

Configuration is managed through YAML files in the `config/` directory:

```yaml
pipeline:
  name: my_pipeline
  parallelism: 4
  checkpoint_interval: 60
  
sources:
  kafka:
    brokers: ["localhost:9092"]
    consumer_group: "analytics"
    
processors:
  transform:
    batch_size: 1000
    
sinks:
  parquet:
    path: /data/lake
    partition_by: [date, hour]
```

## License

MIT License
