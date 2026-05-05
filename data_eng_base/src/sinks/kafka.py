"""Kafka Sink - Writes data to Kafka topics."""

import logging
from typing import List, Dict, Any, Optional
import json

logger = logging.getLogger(__name__)


class KafkaSink:
    """
    Sink that writes data to Kafka topics.
    
    Example:
        sink = KafkaSink(
            topic="processed-events",
            brokers=["localhost:9092"]
        )
    """
    
    def __init__(
        self,
        topic: str,
        brokers: List[str],
        key_field: Optional[str] = None,
        **kwargs
    ):
        self.topic = topic
        self.brokers = brokers
        self.key_field = key_field
        self._producer = None
        self._messages_sent = 0
        self._initialized = False
        
    def initialize(self):
        """Initialize the Kafka producer."""
        try:
            from confluent_kafka import Producer
            
            conf = {'bootstrap.servers': ','.join(self.brokers)}
            self._producer = Producer(conf)
            self._initialized = True
            logger.info(f"Kafka producer initialized for topic: {self.topic}")
            
        except ImportError:
            logger.warning("confluent-kafka not installed, using mock mode")
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def write(self, batch: List[Dict[str, Any]]) -> int:
        """
        Write a batch of records to Kafka.
        
        Args:
            batch: List of record dictionaries
            
        Returns:
            Number of messages sent
        """
        if not self._initialized:
            self.initialize()
            
        if self._producer is None:
            # Mock mode
            logger.debug(f"Mock write of {len(batch)} messages to {self.topic}")
            self._messages_sent += len(batch)
            return len(batch)
            
        count = 0
        for record in batch:
            try:
                key = None
                if self.key_field and self.key_field in record:
                    key = str(record[self.key_field]).encode()
                    
                value = json.dumps(record, default=str).encode()
                
                self._producer.produce(
                    self.topic,
                    key=key,
                    value=value,
                    callback=self._delivery_callback
                )
                count += 1
                
            except Exception as e:
                logger.error(f"Error producing message: {e}")
        
        # Flush to ensure delivery
        self._producer.flush(timeout=5.0)
        self._messages_sent += count
        
        return count
    
    def _delivery_callback(self, err, msg):
        """Callback for message delivery confirmation."""
        if err:
            logger.error(f"Message delivery failed: {err}")
    
    def close(self):
        """Close the Kafka producer."""
        if self._producer:
            self._producer.flush()
            logger.info(f"KafkaSink closed after sending {self._messages_sent} messages")
