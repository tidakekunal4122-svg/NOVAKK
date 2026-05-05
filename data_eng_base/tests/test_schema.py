"""Tests for schema registry and evolution."""

import pytest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from schema.registry import SchemaRegistry, Schema, SchemaField
from schema.evolution import SchemaEvolution, CompatibilityMode


class TestSchemaRegistry:
    """Test SchemaRegistry class."""
    
    def test_register_schema(self):
        """Test registering a new schema."""
        registry = SchemaRegistry()
        
        schema = Schema(
            name="test_schema",
            version=1,
            fields=[
                SchemaField(name="id", dtype="int", nullable=False),
                SchemaField(name="name", dtype="string")
            ]
        )
        
        result = registry.register(schema)
        
        assert result is True
        assert registry.get_latest_version("test_schema") == 1
        
    def test_get_schema(self):
        """Test retrieving a schema."""
        registry = SchemaRegistry()
        
        schema = Schema(
            name="retrieval_test",
            version=1,
            fields=[SchemaField(name="field1", dtype="string")]
        )
        registry.register(schema)
        
        retrieved = registry.get("retrieval_test")
        
        assert retrieved is not None
        assert retrieved.version == 1
        
    def test_list_schemas(self):
        """Test listing registered schemas."""
        registry = SchemaRegistry()
        
        registry.register(Schema(name="schema_a", version=1, fields=[]))
        registry.register(Schema(name="schema_b", version=1, fields=[]))
        
        schemas = registry.list_schemas()
        
        assert "schema_a" in schemas
        assert "schema_b" in schemas
        
    def test_infer_schema(self):
        """Test schema inference from records."""
        registry = SchemaRegistry()
        
        records = [
            {"user_id": "u1", "event": "click", "value": 10},
            {"user_id": "u2", "event": "view", "value": 20}
        ]
        
        schema = registry.infer_schema(records, "inferred")
        
        assert schema.name == "inferred"
        assert len(schema.fields) == 3


class TestSchemaEvolution:
    """Test SchemaEvolution class."""
    
    def test_backward_compatible_add_field(self):
        """Test adding a nullable field is backward compatible."""
        evolution = SchemaEvolution()
        
        old_schema = Schema(
            name="evolving",
            version=1,
            fields=[SchemaField(name="id", dtype="int", nullable=False)]
        )
        
        new_schema = Schema(
            name="evolving",
            version=2,
            fields=[
                SchemaField(name="id", dtype="int", nullable=False),
                SchemaField(name="optional", dtype="string", nullable=True)
            ]
        )
        
        is_compatible, issues = evolution.check_compatibility(
            old_schema, new_schema, CompatibilityMode.BACKWARD
        )
        
        assert is_compatible is True
        assert len(issues) == 0
        
    def test_backward_incompatible_remove_required(self):
        """Test removing a required field breaks backward compatibility."""
        evolution = SchemaEvolution()
        
        old_schema = Schema(
            name="breaking",
            version=1,
            fields=[
                SchemaField(name="id", dtype="int", nullable=False),
                SchemaField(name="required", dtype="string", nullable=False)
            ]
        )
        
        new_schema = Schema(
            name="breaking",
            version=2,
            fields=[SchemaField(name="id", dtype="int", nullable=False)]
        )
        
        is_compatible, issues = evolution.check_compatibility(
            old_schema, new_schema, CompatibilityMode.BACKWARD
        )
        
        assert is_compatible is False
        assert len(issues) > 0
        
    def test_evolve_schema(self):
        """Test evolving a schema with changes."""
        evolution = SchemaEvolution()
        
        old_schema = Schema(
            name="evolved",
            version=1,
            fields=[SchemaField(name="id", dtype="int")]
        )
        
        changes = [
            {"action": "add", "name": "name", "dtype": "string"},
            {"action": "add", "name": "email", "dtype": "string", "nullable": True}
        ]
        
        new_schema = evolution.evolve(old_schema, changes)
        
        assert new_schema.version == 2
        assert len(new_schema.fields) == 3
        
    def test_migrate_record(self):
        """Test migrating a record between schema versions."""
        evolution = SchemaEvolution()
        
        old_schema = Schema(
            name="migrated",
            version=1,
            fields=[
                SchemaField(name="id", dtype="int"),
                SchemaField(name="old_field", dtype="string")
            ]
        )
        
        new_schema = Schema(
            name="migrated",
            version=2,
            fields=[
                SchemaField(name="id", dtype="int"),
                SchemaField(name="new_field", dtype="string", default="default_value")
            ]
        )
        
        record = {"id": 1, "old_field": "value"}
        migrated = evolution.migrate_record(record, old_schema, new_schema)
        
        assert migrated["id"] == 1
        assert migrated["new_field"] == "default_value"
