"""
Window Processor - Applies windowing operations to streaming data.
"""

import logging
from typing import List, Dict, Any, Optional
from collections import deque
import time

logger = logging.getLogger(__name__)


class WindowProcessor:
    """
    Processor that applies sliding or tumbling windows over data streams.
    
    Example:
        processor = WindowProcessor(
            window_size=60,  # 60 seconds
            slide_interval=10,  # slide every 10 seconds
            operation="sum",
            field="amount"
        )
    """
    
    def __init__(
        self,
        window_size: int,
        slide_interval: int = None,
        operation: str = "count",
        field: Optional[str] = None,
        key_field: Optional[str] = None
    ):
        self.window_size = window_size  # in seconds
        self.slide_interval = slide_interval or window_size
        self.operation = operation
        self.field = field
        self.key_field = key_field
        self._windows: Dict[Any, deque] = {}
        self._last_emit = 0
        self._initialized = False
        
    def initialize(self):
        """Initialize the processor."""
        self._initialized = True
        self._last_emit = time.time()
        logger.info(f"WindowProcessor initialized: {self.window_size}s window")
        
    def process(self, batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Process a batch through the window.
        
        Args:
            batch: List of input records with optional timestamp
            
        Returns:
            List of window aggregation results
        """
        if not self._initialized:
            self.initialize()
            
        current_time = time.time()
        
        # Add records to windows
        for record in batch:
            # Extract key if specified
            key = record.get(self.key_field) if self.key_field else "__default__"
            
            if key not in self._windows:
                self._windows[key] = deque()
                
            # Get timestamp from record or use current time
            ts = record.get('_timestamp', current_time)
            self._windows[key].append((ts, record))
        
        # Clean up old windows and emit results
        results = []
        if current_time - self._last_emit >= self.slide_interval:
            for key, window in self._windows.items():
                # Remove expired entries
                cutoff = current_time - self.window_size
                while window and window[0][0] < cutoff:
                    window.popleft()
                
                # Compute aggregation
                if window:
                    result = self._compute_aggregation(list(window), key)
                    results.append(result)
            
            self._last_emit = current_time
            
        return results
    
    def _compute_aggregation(
        self,
        entries: list,
        key: Any
    ) -> Dict[str, Any]:
        """Compute aggregation over window entries."""
        values = [e[1].get(self.field, 1) for e in entries] if self.field else [1] * len(entries)
        
        if self.operation == "sum":
            value = sum(values)
        elif self.operation == "count":
            value = len(values)
        elif self.operation == "avg":
            value = sum(values) / len(values) if values else 0
        elif self.operation == "min":
            value = min(values) if values else 0
        elif self.operation == "max":
            value = max(values) if values else 0
        else:
            value = len(values)
            
        return {
            'window_key': key,
            'window_size': self.window_size,
            'operation': self.operation,
            'value': value,
            'count': len(entries)
        }
    
    def close(self):
        """Cleanup resources."""
        self._windows.clear()
