"""PostgreSQL Source Connector for database ingestion."""

import logging
from typing import Optional, List, Dict, Any

logger = logging.getLogger(__name__)


class PostgresSource:
    """
    PostgreSQL source for database table ingestion.
    
    Example:
        source = PostgresSource(
            host="localhost",
            database="analytics",
            table="events",
            user="reader"
        )
    """
    
    def __init__(
        self,
        host: str,
        database: str,
        table: str,
        user: str,
        password: str = "",
        port: int = 5432,
        query: Optional[str] = None,
        **kwargs
    ):
        self.host = host
        self.database = database
        self.table = table
        self.user = user
        self.password = password
        self.port = port
        self.query = query or f"SELECT * FROM {table}"
        self._connection = None
        self._cursor = None
        self._initialized = False
        
    def initialize(self):
        """Initialize the database connection."""
        try:
            import psycopg2
            
            self._connection = psycopg2.connect(
                host=self.host,
                database=self.database,
                user=self.user,
                password=self.password,
                port=self.port
            )
            self._cursor = self._connection.cursor()
            self._initialized = True
            logger.info(f"PostgreSQL connection established to {self.database}")
            
        except ImportError:
            logger.warning("psycopg2 not installed, using mock mode")
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
    
    def read_batch(self, batch_size: int) -> List[Dict[str, Any]]:
        """
        Read a batch of rows from the database.
        
        Args:
            batch_size: Maximum number of rows to read
            
        Returns:
            List of row dictionaries
        """
        if not self._initialized:
            self.initialize()
            
        batch = []
        
        if self._cursor is None:
            # Mock mode
            return batch
            
        try:
            self._cursor.execute(f"{self.query} LIMIT {batch_size}")
            columns = [desc[0] for desc in self._cursor.description]
            
            for row in self._cursor.fetchall():
                batch.append(dict(zip(columns, row)))
                
        except Exception as e:
            logger.error(f"Error querying database: {e}")
            
        return batch
    
    def close(self):
        """Close the database connection."""
        if self._cursor:
            self._cursor.close()
        if self._connection:
            self._connection.close()
