"""
DataStream Pipeline Framework - Core Module
"""

from .pipeline import Pipeline, PipelineConfig, PipelineState
from .sources.kafka import KafkaSource
from .sources.s3 import S3Source
from .sources.postgres import PostgresSource
from .processors.transform import TransformProcessor
from .processors.aggregate import AggregateProcessor
from .processors.window import WindowProcessor
from .sinks.parquet import ParquetSink
from .sinks.warehouse import WarehouseSink
from .schema.registry import SchemaRegistry
from .checkpoint.store import CheckpointStore

__version__ = "0.1.0"
__all__ = [
    "Pipeline",
    "PipelineConfig",
    "PipelineState",
    "KafkaSource",
    "S3Source",
    "PostgresSource",
    "TransformProcessor",
    "AggregateProcessor",
    "WindowProcessor",
    "ParquetSink",
    "WarehouseSink",
    "SchemaRegistry",
    "CheckpointStore",
]
