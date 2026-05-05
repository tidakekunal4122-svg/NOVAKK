"""
Aggregate Processor - Performs aggregations on data batches.
"""

import logging
from typing import List, Dict, Any, Callable, Optional
from collections import defaultdict

logger = logging.getLogger(__name__)


class AggregateProcessor:
    """
    Processor that performs aggregations over batches.
    
    Supports various aggregation functions like sum, count, avg, min, max.
    
    Example:
        processor = AggregateProcessor(
            group_by=["user_id"],
            aggregations={
                "total_amount": ("sum", "amount"),
                "event_count": ("count", "*")
            }
        )
    """
    
    def __init__(
        self,
        group_by: List[str],
        aggregations: Dict[str, tuple],
        filter_fn: Optional[Callable[[Dict[str, Any]], bool]] = None
    ):
        self.group_by = group_by
        self.aggregations = aggregations
        self.filter_fn = filter_fn
        self._state: Dict[tuple, Dict[str, Any]] = defaultdict(dict)
        self._initialized = False
        
    def initialize(self):
        """Initialize the processor."""
        self._initialized = True
        logger.info(f"AggregateProcessor initialized with groups: {self.group_by}")
        
    def process(self, batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Process a batch and return aggregated results.
        
        Args:
            batch: List of input records
            
        Returns:
            List of aggregated records
        """
        if not self._initialized:
            self.initialize()
            
        # Accumulate values
        for record in batch:
            if self.filter_fn and not self.filter_fn(record):
                continue
                
            # Create group key
            key = tuple(record.get(k) for k in self.group_by)
            
            if key not in self._state:
                self._state[key] = self._init_aggregations()
            
            # Update aggregations
            for agg_name, (agg_func, field) in self.aggregations.items():
                self._update_aggregation(self._state[key], agg_func, field, record, agg_name)
        
        # Return current state as results
        return self._emit_results()
    
    def _init_aggregations(self) -> Dict[str, Any]:
        """Initialize aggregation state."""
        init = {"_count": 0}
        for agg_name, (agg_func, _) in self.aggregations.items():
            if agg_func == "sum":
                init[agg_name] = 0
            elif agg_func in ("min", "avg"):
                init[agg_name] = float('inf')
            elif agg_func == "max":
                init[agg_name] = float('-inf')
            elif agg_func == "count":
                init[agg_name] = 0
        return init
    
    def _update_aggregation(
        self,
        state: Dict[str, Any],
        agg_func: str,
        field: str,
        record: Dict[str, Any],
        agg_name: str
    ):
        """Update a single aggregation."""
        value = record.get(field, 0) if field != "*" else 1
        state["_count"] += 1
        
        if agg_func == "sum":
            state[agg_name] += value
        elif agg_func == "count":
            state[agg_name] += 1
        elif agg_func == "min":
            state[agg_name] = min(state[agg_name], value)
        elif agg_func == "max":
            state[agg_name] = max(state[agg_name], value)
        elif agg_func == "avg":
            # Store sum and count, compute avg on emit
            if f"{agg_name}_sum" not in state:
                state[f"{agg_name}_sum"] = 0
            state[f"{agg_name}_sum"] += value
    
    def _emit_results(self) -> List[Dict[str, Any]]:
        """Emit current aggregation results."""
        results = []
        for key, state in self._state.items():
            result = dict(zip(self.group_by, key))
            
            for agg_name, (agg_func, _) in self.aggregations.items():
                if agg_func == "avg" and f"{agg_name}_sum" in state:
                    result[agg_name] = state[f"{agg_name}_sum"] / state["_count"] if state["_count"] > 0 else 0
                else:
                    result[agg_name] = state.get(agg_name, 0)
                    
            results.append(result)
            
        return results
    
    def close(self):
        """Cleanup resources."""
        self._state.clear()
