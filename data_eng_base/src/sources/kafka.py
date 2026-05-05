"""
Kafka Source Connector

Provides integration with Apache Kafka for streaming data ingestion.
"""

import logging
from typing import Optional, List, Dict, Any
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class KafkaConfig:
    """Configuration for Kafka consumer."""
    topic: str
    brokers: List[str]
    consumer_group: str = "datastream-default"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    max_poll_records: int = 1000
    session_timeout_ms: int = 30000


class KafkaSource:
    """
    Kafka source for streaming data ingestion.
    
    Example:
        source = KafkaSource(
            topic="user-events",
            brokers=["localhost:9092"],
            consumer_group="analytics-pipeline"
        )
    """
    
    def __init__(
        self,
        topic: str,
        brokers: List[str],
        consumer_group: Optional[str] = None,
        **kwargs
    ):
        self.config = KafkaConfig(
            topic=topic,
            brokers=brokers,
            consumer_group=consumer_group or "datastream-default",
            **kwargs
        )
        self._consumer = None
        self._initialized = False
        
    def initialize(self):
        """Initialize the Kafka consumer."""
        try:
            from confluent_kafka import Consumer
            
            conf = {
                'bootstrap.servers': ','.join(self.config.brokers),
                'group.id': self.config.consumer_group,
                'auto.offset.reset': self.config.auto_offset_reset,
                'enable.auto.commit': self.config.enable_auto_commit,
            }
            
            self._consumer = Consumer(conf)
            self._consumer.subscribe([self.config.topic])
            self._initialized = True
            logger.info(f"Kafka consumer initialized for topic: {self.config.topic}")
            
        except ImportError:
            logger.warning("confluent-kafka not installed, using mock mode")
            self._initialized = True
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            raise
    
    def read_batch(self, batch_size: int) -> List[Dict[str, Any]]:
        """
        Read a batch of messages from Kafka.
        
        Args:
            batch_size: Maximum number of messages to read
            
        Returns:
            List of message dictionaries
        """
        if not self._initialized:
            self.initialize()
            
        batch = []
        
        if self._consumer is None:
            # Mock mode - return empty batch
            return batch
            
        try:
            messages = self._consumer.consume(batch_size, timeout=1.0)
            for msg in messages:
                if msg.error():
                    logger.error(f"Kafka error: {msg.error()}")
                    continue
                batch.append({
                    'key': msg.key().decode() if msg.key() else None,
                    'value': msg.value().decode() if msg.value() else None,
                    'topic': msg.topic(),
                    'partition': msg.partition(),
                    'offset': msg.offset(),
                    'timestamp': msg.timestamp()
                })
        except Exception as e:
            logger.error(f"Error consuming messages: {e}")
            
        return batch
    
    def commit(self, offset: int):
        """Commit offset to Kafka."""
        if self._consumer:
            self._consumer.commit()
    
    def close(self):
        """Close the Kafka consumer."""
        if self._consumer:
            self._consumer.close()
            logger.info("Kafka consumer closed")
