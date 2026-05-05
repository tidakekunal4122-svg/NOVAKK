"""
Schema Registry - Manages data schemas with versioning.
"""

import logging
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, field
from datetime import datetime
import hashlib

logger = logging.getLogger(__name__)


@dataclass
class SchemaField:
    """Definition of a schema field."""
    name: str
    dtype: str
    nullable: bool = True
    default: Any = None
    description: str = ""


@dataclass
class Schema:
    """A versioned schema definition."""
    name: str
    version: int
    fields: List[SchemaField]
    created_at: datetime = field(default_factory=datetime.now)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert schema to dictionary."""
        return {
            'name': self.name,
            'version': self.version,
            'fields': [
                {
                    'name': f.name,
                    'dtype': f.dtype,
                    'nullable': f.nullable,
                    'default': f.default
                }
                for f in self.fields
            ],
            'created_at': self.created_at.isoformat()
        }
    
    def fingerprint(self) -> str:
        """Generate a unique fingerprint for this schema."""
        content = str(self.to_dict())
        return hashlib.md5(content.encode()).hexdigest()[:16]


class SchemaRegistry:
    """
    Registry for managing data schemas with versioning.
    
    Example:
        registry = SchemaRegistry()
        schema = Schema(
            name="user_event",
            version=1,
            fields=[
                SchemaField("user_id", "string", nullable=False),
                SchemaField("event_type", "string"),
                SchemaField("timestamp", "datetime")
            ]
        )
        registry.register(schema)
    """
    
    def __init__(self):
        self._schemas: Dict[str, Dict[int, Schema]] = {}
        self._latest: Dict[str, int] = {}
        
    def register(self, schema: Schema) -> bool:
        """
        Register a new schema version.
        
        Args:
            schema: The schema to register
            
        Returns:
            True if registration succeeded
        """
        name = schema.name
        
        if name not in self._schemas:
            self._schemas[name] = {}
            
        # Check if this version already exists
        if schema.version in self._schemas[name]:
            logger.warning(f"Schema {name} v{schema.version} already registered")
            return False
            
        self._schemas[name][schema.version] = schema
        
        # Update latest version
        if name not in self._latest or schema.version > self._latest[name]:
            self._latest[name] = schema.version
            
        logger.info(f"Registered schema {name} v{schema.version}")
        return True
    
    def get(self, name: str, version: Optional[int] = None) -> Optional[Schema]:
        """
        Get a schema by name and optional version.
        
        Args:
            name: Schema name
            version: Schema version (latest if not specified)
            
        Returns:
            The schema or None if not found
        """
        if name not in self._schemas:
            return None
            
        if version is None:
            version = self._latest.get(name)
            
        return self._schemas[name].get(version)
    
    def get_latest_version(self, name: str) -> Optional[int]:
        """Get the latest version number for a schema."""
        return self._latest.get(name)
    
    def list_schemas(self) -> List[str]:
        """List all registered schema names."""
        return list(self._schemas.keys())
    
    def list_versions(self, name: str) -> List[int]:
        """List all versions for a schema."""
        if name not in self._schemas:
            return []
        return sorted(self._schemas[name].keys())
    
    def infer_schema(self, records: List[Dict[str, Any]], name: str) -> Schema:
        """
        Infer a schema from sample records.
        
        Args:
            records: Sample data records
            name: Name for the inferred schema
            
        Returns:
            An inferred schema
        """
        if not records:
            raise ValueError("Cannot infer schema from empty records")
            
        fields = []
        for key, value in records[0].items():
            dtype = type(value).__name__
            nullable = any(r.get(key) is None for r in records)
            fields.append(SchemaField(name=key, dtype=dtype, nullable=nullable))
            
        version = (self.get_latest_version(name) or 0) + 1
        schema = Schema(name=name, version=version, fields=fields)
        
        return schema
