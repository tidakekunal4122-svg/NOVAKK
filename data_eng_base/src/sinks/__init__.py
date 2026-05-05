"""Sinks module - Data output connectors."""

from .parquet import ParquetSink
from .warehouse import WarehouseSink
from .kafka import KafkaSink

__all__ = ["ParquetSink", "WarehouseSink", "KafkaSink"]
