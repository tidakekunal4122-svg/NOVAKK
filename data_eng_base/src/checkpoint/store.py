"""
Checkpoint Store - Manages pipeline state for fault tolerance.
"""

import logging
import json
from typing import Dict, Any, Optional
from pathlib import Path
from datetime import datetime

logger = logging.getLogger(__name__)


class CheckpointStore:
    """
    Stores and retrieves pipeline checkpoints for fault-tolerant processing.
    
    Supports local file system and in-memory storage.
    
    Example:
        store = CheckpointStore(path="/var/checkpoints")
        store.save("pipeline-1", {"offset": 1000, "state": {...}})
        checkpoint = store.load("pipeline-1")
    """
    
    def __init__(self, path: Optional[str] = None, in_memory: bool = False):
        self.path = Path(path) if path else None
        self.in_memory = in_memory or (path is None)
        self._memory_store: Dict[str, Dict[str, Any]] = {}
        
        if not self.in_memory and self.path:
            self.path.mkdir(parents=True, exist_ok=True)
            
    def save(
        self,
        pipeline_id: str,
        state: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Save a checkpoint for a pipeline.
        
        Args:
            pipeline_id: Unique pipeline identifier
            state: The state to checkpoint
            metadata: Optional metadata (timestamp added automatically)
            
        Returns:
            True if save succeeded
        """
        checkpoint = {
            'pipeline_id': pipeline_id,
            'state': state,
            'metadata': metadata or {},
            'created_at': datetime.now().isoformat()
        }
        
        try:
            if self.in_memory:
                self._memory_store[pipeline_id] = checkpoint
            elif self.path:
                checkpoint_file = self.path / f"{pipeline_id}.checkpoint"
                with open(checkpoint_file, 'w') as f:
                    json.dump(checkpoint, f, indent=2, default=str)
                    
            logger.debug(f"Saved checkpoint for pipeline: {pipeline_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to save checkpoint: {e}")
            return False
    
    def load(self, pipeline_id: str) -> Optional[Dict[str, Any]]:
        """
        Load a checkpoint for a pipeline.
        
        Args:
            pipeline_id: Unique pipeline identifier
            
        Returns:
            The checkpoint data or None if not found
        """
        try:
            if self.in_memory:
                return self._memory_store.get(pipeline_id)
            elif self.path:
                checkpoint_file = self.path / f"{pipeline_id}.checkpoint"
                if checkpoint_file.exists():
                    with open(checkpoint_file, 'r') as f:
                        return json.load(f)
                        
        except Exception as e:
            logger.error(f"Failed to load checkpoint: {e}")
            
        return None
    
    def delete(self, pipeline_id: str) -> bool:
        """
        Delete a checkpoint.
        
        Args:
            pipeline_id: Unique pipeline identifier
            
        Returns:
            True if deletion succeeded
        """
        try:
            if self.in_memory:
                if pipeline_id in self._memory_store:
                    del self._memory_store[pipeline_id]
                    return True
            elif self.path:
                checkpoint_file = self.path / f"{pipeline_id}.checkpoint"
                if checkpoint_file.exists():
                    checkpoint_file.unlink()
                    return True
                    
            return False
            
        except Exception as e:
            logger.error(f"Failed to delete checkpoint: {e}")
            return False
    
    def list_checkpoints(self) -> list:
        """List all available checkpoint IDs."""
        if self.in_memory:
            return list(self._memory_store.keys())
        elif self.path:
            return [f.stem for f in self.path.glob("*.checkpoint")]
        return []
    
    def get_latest_offset(self, pipeline_id: str) -> Optional[int]:
        """
        Get the latest offset from a checkpoint.
        
        Args:
            pipeline_id: Unique pipeline identifier
            
        Returns:
            The offset value or None
        """
        checkpoint = self.load(pipeline_id)
        if checkpoint:
            state = checkpoint.get('state', {})
            return state.get('offset') or state.get('position')
        return None
