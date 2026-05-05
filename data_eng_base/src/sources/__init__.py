"""Sources module - Data ingestion connectors."""

from .kafka import KafkaSource
from .s3 import S3Source
from .postgres import PostgresSource

__all__ = ["KafkaSource", "S3Source", "PostgresSource"]
