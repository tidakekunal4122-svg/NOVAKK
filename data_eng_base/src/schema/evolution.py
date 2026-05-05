"""
Schema Evolution - Handles schema changes and compatibility.
"""

import logging
from typing import Dict, Any, List, Optional, Tuple
from .registry import Schema, SchemaField

logger = logging.getLogger(__name__)


class CompatibilityMode:
    """Schema compatibility modes."""
    BACKWARD = "backward"  # New schema can read old data
    FORWARD = "forward"    # Old schema can read new data
    FULL = "full"          # Both backward and forward compatible
    NONE = "none"          # No compatibility required


class SchemaEvolution:
    """
    Handles schema evolution and compatibility checking.
    
    Example:
        evolution = SchemaEvolution()
        is_compatible, issues = evolution.check_compatibility(
            old_schema, new_schema, CompatibilityMode.BACKWARD
        )
    """
    
    def __init__(self, default_mode: str = CompatibilityMode.BACKWARD):
        self.default_mode = default_mode
        
    def check_compatibility(
        self,
        old_schema: Schema,
        new_schema: Schema,
        mode: Optional[str] = None
    ) -> Tuple[bool, List[str]]:
        """
        Check if a new schema is compatible with an old schema.
        
        Args:
            old_schema: The previous schema version
            new_schema: The new schema version
            mode: Compatibility mode to use
            
        Returns:
            Tuple of (is_compatible, list_of_issues)
        """
        mode = mode or self.default_mode
        issues = []
        
        old_fields = {f.name: f for f in old_schema.fields}
        new_fields = {f.name: f for f in new_schema.fields}
        
        if mode == CompatibilityMode.NONE:
            return True, []
            
        if mode in (CompatibilityMode.BACKWARD, CompatibilityMode.FULL):
            # Check that new schema can read old data
            issues.extend(self._check_backward_compat(old_fields, new_fields))
            
        if mode in (CompatibilityMode.FORWARD, CompatibilityMode.FULL):
            # Check that old schema can read new data
            issues.extend(self._check_forward_compat(old_fields, new_fields))
            
        return len(issues) == 0, issues
    
    def _check_backward_compat(
        self,
        old_fields: Dict[str, SchemaField],
        new_fields: Dict[str, SchemaField]
    ) -> List[str]:
        """Check backward compatibility - new schema reads old data."""
        issues = []
        
        # All required fields in old schema must exist in new schema
        for name, field in old_fields.items():
            if not field.nullable and field.default is None:
                if name not in new_fields:
                    issues.append(
                        f"Required field '{name}' removed in new schema"
                    )
                elif new_fields[name].dtype != field.dtype:
                    issues.append(
                        f"Field '{name}' type changed from {field.dtype} to {new_fields[name].dtype}"
                    )
                    
        return issues
    
    def _check_forward_compat(
        self,
        old_fields: Dict[str, SchemaField],
        new_fields: Dict[str, SchemaField]
    ) -> List[str]:
        """Check forward compatibility - old schema reads new data."""
        issues = []
        
        # All required fields in new schema must exist in old schema
        for name, field in new_fields.items():
            if not field.nullable and field.default is None:
                if name not in old_fields:
                    issues.append(
                        f"New required field '{name}' breaks forward compatibility"
                    )
                    
        return issues
    
    def evolve(
        self,
        old_schema: Schema,
        changes: List[Dict[str, Any]]
    ) -> Schema:
        """
        Evolve a schema by applying changes.
        
        Args:
            old_schema: The current schema
            changes: List of changes to apply
                     Each change is a dict with 'action' and field details
                     
        Returns:
            The evolved schema
        """
        from .registry import SchemaField
        
        fields = list(old_schema.fields)
        
        for change in changes:
            action = change.get('action')
            
            if action == 'add':
                fields.append(SchemaField(
                    name=change['name'],
                    dtype=change['dtype'],
                    nullable=change.get('nullable', True),
                    default=change.get('default')
                ))
                
            elif action == 'remove':
                fields = [f for f in fields if f.name != change['name']]
                
            elif action == 'modify':
                for i, f in enumerate(fields):
                    if f.name == change['name']:
                        fields[i] = SchemaField(
                            name=f.name,
                            dtype=change.get('dtype', f.dtype),
                            nullable=change.get('nullable', f.nullable),
                            default=change.get('default', f.default)
                        )
                        
        return Schema(
            name=old_schema.name,
            version=old_schema.version + 1,
            fields=fields
        )
    
    def migrate_record(
        self,
        record: Dict[str, Any],
        from_schema: Schema,
        to_schema: Schema
    ) -> Dict[str, Any]:
        """
        Migrate a record from one schema version to another.
        
        Args:
            record: The input record
            from_schema: Source schema version
            to_schema: Target schema version
            
        Returns:
            The migrated record
        """
        result = {}
        to_fields = {f.name: f for f in to_schema.fields}
        
        for field in to_schema.fields:
            if field.name in record:
                result[field.name] = record[field.name]
            elif field.default is not None:
                result[field.name] = field.default
            elif field.nullable:
                result[field.name] = None
            else:
                logger.warning(
                    f"Cannot migrate: field '{field.name}' has no value and no default"
                )
                
        return result
