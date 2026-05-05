"""
Parquet Sink - Writes data batches to Parquet files.
"""

import logging
from typing import List, Dict, Any, Optional
from pathlib import Path
from datetime import datetime

logger = logging.getLogger(__name__)


class ParquetSink:
    """
    Sink that writes data to Parquet files with optional partitioning.
    
    Example:
        sink = ParquetSink(
            path="/data/lake/events",
            partition_by=["date", "hour"],
            compression="snappy"
        )
    """
    
    def __init__(
        self,
        path: str,
        partition_by: Optional[List[str]] = None,
        compression: str = "snappy",
        filename_prefix: str = "data"
    ):
        self.path = Path(path)
        self.partition_by = partition_by or []
        self.compression = compression
        self.filename_prefix = filename_prefix
        self._file_count = 0
        self._initialized = False
        
    def initialize(self):
        """Initialize the sink."""
        self.path.mkdir(parents=True, exist_ok=True)
        self._initialized = True
        logger.info(f"ParquetSink initialized at {self.path}")
        
    def write(self, batch: List[Dict[str, Any]]) -> str:
        """
        Write a batch of records to a Parquet file.
        
        Args:
            batch: List of record dictionaries
            
        Returns:
            Path to the written file
        """
        if not self._initialized:
            self.initialize()
            
        if not batch:
            return ""
            
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
            
            # Convert to table
            table = pa.Table.from_pylist(batch)
            
            # Determine output path
            if self.partition_by:
                partition_values = {
                    k: batch[0].get(k, "unknown") for k in self.partition_by
                }
                partition_path = "/".join(f"{k}={v}" for k, v in partition_values.items())
                output_dir = self.path / partition_path
            else:
                output_dir = self.path
                
            output_dir.mkdir(parents=True, exist_ok=True)
            
            # Generate filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"{self.filename_prefix}_{self._file_count}_{timestamp}.parquet"
            output_path = output_dir / filename
            
            # Write parquet file
            pq.write_table(
                table,
                output_path,
                compression=self.compression
            )
            
            self._file_count += 1
            logger.info(f"Wrote {len(batch)} records to {output_path}")
            return str(output_path)
            
        except ImportError:
            logger.warning("pyarrow not installed, writing JSON fallback")
            return self._write_json_fallback(batch)
        except Exception as e:
            logger.error(f"Error writing parquet: {e}")
            raise
    
    def _write_json_fallback(self, batch: List[Dict[str, Any]]) -> str:
        """Fallback to JSON if pyarrow is not available."""
        import json
        
        output_path = self.path / f"{self.filename_prefix}_{self._file_count}.json"
        with open(output_path, 'w') as f:
            json.dump(batch, f, indent=2, default=str)
            
        self._file_count += 1
        return str(output_path)
    
    def close(self):
        """Close the sink."""
        logger.info(f"ParquetSink closed after writing {self._file_count} files")
