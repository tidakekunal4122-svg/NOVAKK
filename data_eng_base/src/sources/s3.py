"""S3 Source Connector for reading data from AWS S3."""

import logging
from typing import Optional, List, Dict, Any
from pathlib import Path

logger = logging.getLogger(__name__)


class S3Source:
    """
    S3 source for batch data ingestion from AWS S3.
    
    Example:
        source = S3Source(
            bucket="data-lake",
            prefix="events/raw/",
            aws_region="us-east-1"
        )
    """
    
    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        aws_region: Optional[str] = None,
        **kwargs
    ):
        self.bucket = bucket
        self.prefix = prefix
        self.aws_region = aws_region
        self._client = None
        self._initialized = False
        
    def initialize(self):
        """Initialize the S3 client."""
        try:
            import boto3
            
            kwargs = {}
            if self.aws_region:
                kwargs['region_name'] = self.aws_region
                
            self._client = boto3.client('s3', **kwargs)
            self._initialized = True
            logger.info(f"S3 client initialized for bucket: {self.bucket}")
            
        except ImportError:
            logger.warning("boto3 not installed, using mock mode")
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to initialize S3 client: {e}")
            raise
    
    def read_batch(self, batch_size: int) -> List[Dict[str, Any]]:
        """
        Read a batch of objects from S3.
        
        Args:
            batch_size: Maximum number of objects to read
            
        Returns:
            List of object dictionaries with key and content
        """
        if not self._initialized:
            self.initialize()
            
        batch = []
        
        if self._client is None:
            # Mock mode
            return batch
            
        try:
            response = self._client.list_objects_v2(
                Bucket=self.bucket,
                Prefix=self.prefix,
                MaxKeys=batch_size
            )
            
            for obj in response.get('Contents', []):
                body = self._client.get_object(
                    Bucket=self.bucket,
                    Key=obj['Key']
                )['Body'].read()
                
                batch.append({
                    'key': obj['Key'],
                    'content': body,
                    'size': obj['Size'],
                    'last_modified': obj['LastModified']
                })
                
        except Exception as e:
            logger.error(f"Error reading from S3: {e}")
            
        return batch
    
    def close(self):
        """Close the S3 client."""
        if self._client:
            self._client.close()
