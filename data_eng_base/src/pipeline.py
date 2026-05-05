"""
DataStream Pipeline Framework - Core Pipeline Orchestration

This module provides the main Pipeline class and configuration management
for orchestrating data flow from sources through processors to sinks.
"""

import logging
import time
import threading
from enum import Enum
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from pathlib import Path
import yaml

logger = logging.getLogger(__name__)


class PipelineState(Enum):
    """Pipeline execution states."""
    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    FAILED = "failed"
    COMPLETED = "completed"


@dataclass
class PipelineConfig:
    """Configuration for pipeline execution."""
    name: str
    parallelism: int = 4
    checkpoint_interval: int = 60
    batch_size: int = 1000
    max_retries: int = 3
    retry_delay: float = 1.0
    timeout: Optional[float] = None
    
    @classmethod
    def from_yaml(cls, path: str) -> "PipelineConfig":
        """Load configuration from a YAML file."""
        with open(path, 'r') as f:
            config = yaml.safe_load(f)
        return cls(
            name=config.get('pipeline', {}).get('name', 'unnamed'),
            parallelism=config.get('pipeline', {}).get('parallelism', 4),
            checkpoint_interval=config.get('pipeline', {}).get('checkpoint_interval', 60),
            batch_size=config.get('processors', {}).get('transform', {}).get('batch_size', 1000),
        )


class Pipeline:
    """
    Main pipeline orchestration class.
    
    A pipeline consists of:
    - One or more sources that ingest data
    - Zero or more processors that transform data
    - One or more sinks that output data
    
    Example:
        pipeline = Pipeline(name="user_events")
        pipeline.add_source(KafkaSource(topic="events"))
        pipeline.add_processor(lambda x: {"id": x["uid"]})
        pipeline.add_sink(ParquetSink(path="/data/output"))
        pipeline.run()
    """
    
    def __init__(self, name: str, config: Optional[PipelineConfig] = None):
        self.name = name
        self.config = config or PipelineConfig(name=name)
        self._state = PipelineState.CREATED
        self._sources: list = []
        self._processors: list = []
        self._sinks: list = []
        self._metrics: dict = {}
        self._lock = threading.Lock()
        self._checkpoint_callback: Optional[Callable] = None
        
    @property
    def state(self) -> PipelineState:
        """Get current pipeline state."""
        return self._state
    
    def add_source(self, source: Any) -> "Pipeline":
        """Add a data source to the pipeline."""
        self._sources.append(source)
        logger.info(f"Added source: {source.__class__.__name__}")
        return self
    
    def add_processor(self, processor: Any) -> "Pipeline":
        """Add a processor to the pipeline. Can be a callable or Processor instance."""
        if callable(processor):
            from .processors.transform import TransformProcessor
            processor = TransformProcessor(transform_fn=processor)
        self._processors.append(processor)
        logger.info(f"Added processor: {processor.__class__.__name__}")
        return self
    
    def add_sink(self, sink: Any) -> "Pipeline":
        """Add a data sink to the pipeline."""
        self._sinks.append(sink)
        logger.info(f"Added sink: {sink.__class__.__name__}")
        return self
    
    def set_checkpoint_callback(self, callback: Callable) -> "Pipeline":
        """Set a callback function for checkpoint events."""
        self._checkpoint_callback = callback
        return self
    
    def run(self) -> bool:
        """
        Execute the pipeline.
        
        Returns:
            True if pipeline completed successfully, False otherwise.
        """
        logger.info(f"Starting pipeline: {self.name}")
        self._state = PipelineState.RUNNING
        
        try:
            # Initialize all components
            for source in self._sources:
                if hasattr(source, 'initialize'):
                    source.initialize()
            
            for processor in self._processors:
                if hasattr(processor, 'initialize'):
                    processor.initialize()
                    
            for sink in self._sinks:
                if hasattr(sink, 'initialize'):
                    sink.initialize()
            
            # Main processing loop
            self._process_loop()
            
            self._state = PipelineState.COMPLETED
            logger.info(f"Pipeline completed: {self.name}")
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed: {e}")
            self._state = PipelineState.FAILED
            return False
        finally:
            # Cleanup
            self._cleanup()
    
    def _process_loop(self):
        """Main data processing loop."""
        start_time = time.time()
        records_processed = 0
        
        for source in self._sources:
            if not hasattr(source, 'read_batch'):
                continue
                
            while True:
                # Check timeout
                if self.config.timeout and (time.time() - start_time) > self.config.timeout:
                    logger.warning("Pipeline timeout reached")
                    break
                
                # Read batch from source
                batch = source.read_batch(self.config.batch_size)
                if not batch:
                    break
                
                # Process through all processors
                for processor in self._processors:
                    batch = processor.process(batch)
                
                # Write to all sinks
                for sink in self._sinks:
                    sink.write(batch)
                
                records_processed += len(batch)
                
                # Checkpoint if needed
                if (records_processed % (self.config.batch_size * 10)) == 0:
                    self._checkpoint(records_processed)
        
        self._metrics['records_processed'] = records_processed
        self._metrics['duration_seconds'] = time.time() - start_time
    
    def _checkpoint(self, offset: int):
        """Create a checkpoint at the current offset."""
        logger.info(f"Creating checkpoint at offset: {offset}")
        if self._checkpoint_callback:
            self._checkpoint_callback(offset)
    
    def _cleanup(self):
        """Cleanup resources."""
        for source in self._sources:
            if hasattr(source, 'close'):
                source.close()
        for processor in self._processors:
            if hasattr(processor, 'close'):
                processor.close()
        for sink in self._sinks:
            if hasattr(sink, 'close'):
                sink.close()
    
    def get_metrics(self) -> dict:
        """Get pipeline execution metrics."""
        return self._metrics.copy()
