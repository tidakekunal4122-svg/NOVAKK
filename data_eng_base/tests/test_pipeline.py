"""Tests for the Pipeline class."""

import pytest
from pathlib import Path
import sys

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from pipeline import Pipeline, PipelineConfig, PipelineState


class TestPipelineConfig:
    """Test PipelineConfig class."""
    
    def test_default_config(self):
        """Test default configuration values."""
        config = PipelineConfig(name="test")
        
        assert config.name == "test"
        assert config.parallelism == 4
        assert config.checkpoint_interval == 60
        assert config.batch_size == 1000
        assert config.max_retries == 3
        
    def test_custom_config(self):
        """Test custom configuration values."""
        config = PipelineConfig(
            name="custom",
            parallelism=8,
            checkpoint_interval=120,
            batch_size=500
        )
        
        assert config.parallelism == 8
        assert config.checkpoint_interval == 120
        assert config.batch_size == 500


class TestPipeline:
    """Test Pipeline class."""
    
    def test_pipeline_creation(self):
        """Test basic pipeline creation."""
        pipeline = Pipeline(name="test_pipeline")
        
        assert pipeline.name == "test_pipeline"
        assert pipeline.state == PipelineState.CREATED
        
    def test_pipeline_with_config(self):
        """Test pipeline with custom config."""
        config = PipelineConfig(name="configured", parallelism=2)
        pipeline = Pipeline(name="test", config=config)
        
        assert pipeline.config.parallelism == 2
        
    def test_add_source(self):
        """Test adding a source to pipeline."""
        pipeline = Pipeline(name="test")
        
        # Mock source
        class MockSource:
            pass
            
        source = MockSource()
        result = pipeline.add_source(source)
        
        assert result is pipeline  # Fluent interface
        assert len(pipeline._sources) == 1
        
    def test_add_processor_callable(self):
        """Test adding a callable processor."""
        pipeline = Pipeline(name="test")
        
        transform_fn = lambda x: {"id": x.get("user_id")}
        result = pipeline.add_processor(transform_fn)
        
        assert result is pipeline
        assert len(pipeline._processors) == 1
        
    def test_add_sink(self):
        """Test adding a sink to pipeline."""
        pipeline = Pipeline(name="test")
        
        # Mock sink
        class MockSink:
            pass
            
        sink = MockSink()
        result = pipeline.add_sink(sink)
        
        assert result is pipeline
        assert len(pipeline._sinks) == 1
        
    def test_pipeline_run_empty(self):
        """Test running a pipeline with no sources."""
        pipeline = Pipeline(name="empty")
        result = pipeline.run()
        
        assert result is True
        assert pipeline.state == PipelineState.COMPLETED
        
    def test_get_metrics(self):
        """Test getting pipeline metrics after run."""
        pipeline = Pipeline(name="metrics_test")
        pipeline.run()
        
        metrics = pipeline.get_metrics()
        assert isinstance(metrics, dict)
