"""
Transform Processor - Applies transformations to data batches.
"""

import logging
from typing import Callable, List, Dict, Any, Optional

logger = logging.getLogger(__name__)


class TransformProcessor:
    """
    Processor that applies a transformation function to each record.
    
    Example:
        processor = TransformProcessor(
            transform_fn=lambda x: {"id": x["user_id"], "value": x["amount"] * 1.1}
        )
    """
    
    def __init__(
        self,
        transform_fn: Callable[[Dict[str, Any]], Dict[str, Any]],
        filter_fn: Optional[Callable[[Dict[str, Any]], bool]] = None
    ):
        self.transform_fn = transform_fn
        self.filter_fn = filter_fn
        self._initialized = False
        
    def initialize(self):
        """Initialize the processor."""
        self._initialized = True
        logger.info("TransformProcessor initialized")
        
    def process(self, batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Process a batch of records.
        
        Args:
            batch: List of input records
            
        Returns:
            List of transformed records
        """
        if not self._initialized:
            self.initialize()
            
        result = []
        for record in batch:
            # Apply filter if provided
            if self.filter_fn and not self.filter_fn(record):
                continue
                
            try:
                transformed = self.transform_fn(record)
                if transformed is not None:
                    result.append(transformed)
            except Exception as e:
                logger.error(f"Transform error: {e}")
                
        return result
    
    def close(self):
        """Cleanup resources."""
        pass
