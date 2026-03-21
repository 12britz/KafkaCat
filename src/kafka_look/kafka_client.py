"""Kafka client wrapper for kafka-look."""

import json
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterator, Optional

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from .config import KafkaConfig, get_config


@dataclass
class KafkaMessage:
    topic: str
    partition: int
    offset: int
    timestamp: datetime
    key: Optional[bytes]
    value: Optional[bytes]
    headers: dict[str, str]
    
    @property
    def key_str(self) -> str:
        if self.key is None:
            return ""
        try:
            return self.key.decode("utf-8")
        except Exception:
            return self.key.hex()
    
    @property
    def value_str(self) -> str:
        if self.value is None:
            return ""
        try:
            return self.value.decode("utf-8")
        except Exception:
            return self.value.hex()
    
    @property
    def value_json(self) -> Optional[dict[str, Any]]:
        try:
            return json.loads(self.value_str)
        except Exception:
            return None


@dataclass
class TopicInfo:
    name: str
    partitions: int
    message_count: Optional[int] = None


class KafkaClient:
    def __init__(self, config: Optional[KafkaConfig] = None):
        self.config = config or get_config().kafka
        self._consumer: Optional[Consumer] = None
        self._producer: Optional[Producer] = None
        self._admin: Optional[AdminClient] = None
        self._connected = False
    
    def _get_consumer_config(self) -> dict[str, Any]:
        config = {
            "bootstrap.servers": self.config.bootstrap_servers,
            "group.id": self.config.group_id,
            "auto.offset.reset": self.config.auto_offset_reset,
            "enable.auto.commit": True,
            "security.protocol": self.config.security_protocol,
        }
        
        if self.config.security_protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
            config["sasl.mechanism"] = self.config.sasl_mechanism
            if self.config.sasl_username:
                config["sasl.username"] = self.config.sasl_username
            if self.config.sasl_password:
                config["sasl.password"] = self.config.sasl_password
        
        if self.config.ssl_ca_location:
            config["ssl.ca.location"] = self.config.ssl_ca_location
        
        return config
    
    def _get_producer_config(self) -> dict[str, Any]:
        config = {
            "bootstrap.servers": self.config.bootstrap_servers,
            "security.protocol": self.config.security_protocol,
            "acks": "all",
        }
        
        if self.config.security_protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
            config["sasl.mechanism"] = self.config.sasl_mechanism
            if self.config.sasl_username:
                config["sasl.username"] = self.config.sasl_username
            if self.config.sasl_password:
                config["sasl.password"] = self.config.sasl_password
        
        if self.config.ssl_ca_location:
            config["ssl.ca.location"] = self.config.ssl_ca_location
        
        return config
    
    def connect(self) -> bool:
        try:
            self._admin = AdminClient(self._get_consumer_config())
            self._connected = True
            return True
        except Exception as e:
            self._connected = False
            raise ConnectionError(f"Failed to connect to Kafka: {e}")
    
    def disconnect(self):
        if self._consumer:
            self._consumer.close()
            self._consumer = None
        if self._producer:
            self._producer.flush()
            self._producer = None
        self._admin = None
        self._connected = False
    
    def is_connected(self) -> bool:
        return self._connected and self._admin is not None
    
    def list_topics(self) -> list[TopicInfo]:
        if not self._admin:
            raise ConnectionError("Not connected to Kafka")
        
        try:
            metadata = self._admin.list_topics(timeout=10)
            topics = []
            for topic_name, topic_metadata in metadata.topics.items():
                if not topic_name.startswith("__"):
                    topics.append(TopicInfo(
                        name=topic_name,
                        partitions=len(topic_metadata.partitions)
                    ))
            return sorted(topics, key=lambda t: t.name)
        except Exception as e:
            raise RuntimeError(f"Failed to list topics: {e}")
    
    def consume_messages(
        self,
        topic: str,
        partition: Optional[int] = None,
        offset: int = -2,
        count: int = 100,
        timeout: float = 1.0,
    ) -> list[KafkaMessage]:
        consumer_config = self._get_consumer_config()
        consumer_config["enable.auto.commit"] = False
        
        consumer = Consumer(consumer_config)
        messages: list[KafkaMessage] = []
        
        try:
            if partition is not None:
                partitions = [TopicPartition(topic, partition, offset)]
            else:
                metadata = self._admin.list_topics(topic, timeout=10)
                partitions = []
                for p_id, p_meta in metadata.topics[topic].partitions.items():
                    partitions.append(TopicPartition(topic, p_id, offset))
            
            consumer.assign(partitions)
            
            start_time = time.time()
            while len(messages) < count:
                if time.time() - start_time > timeout * 10:
                    break
                
                msg = consumer.poll(timeout=timeout)
                if msg is None:
                    continue
                
                if msg.error():
                    continue
                
                timestamp_type, timestamp_value = msg.timestamp()
                
                messages.append(KafkaMessage(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    timestamp=datetime.fromtimestamp(timestamp_value / 1000) if timestamp_value else datetime.now(),
                    key=msg.key(),
                    value=msg.value(),
                    headers={k: v for k, v in (msg.headers() or [])}
                ))
            
            consumer.commit()
        finally:
            consumer.close()
        
        return messages
    
    def consume_live(
        self,
        topic: str,
        partition: Optional[int] = None,
        callback: Optional[Callable[[KafkaMessage], None]] = None,
        filter_key: Optional[str] = None,
        filter_value: Optional[str] = None,
    ) -> Iterator[KafkaMessage]:
        consumer_config = self._get_consumer_config()
        consumer_config["enable.auto.commit"] = True
        
        consumer = Consumer(consumer_config)
        
        try:
            if partition is not None:
                partitions = [TopicPartition(topic, partition)]
            else:
                metadata = self._admin.list_topics(topic, timeout=10)
                partitions = []
                for p_id, p_meta in metadata.topics[topic].partitions.items():
                    partitions.append(TopicPartition(topic, p_id))
            
            consumer.assign(partitions)
            
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                
                if msg.error():
                    continue
                
                timestamp_type, timestamp_value = msg.timestamp()
                
                kafka_msg = KafkaMessage(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    timestamp=datetime.fromtimestamp(timestamp_value / 1000) if timestamp_value else datetime.now(),
                    key=msg.key(),
                    value=msg.value(),
                    headers={k: v for k, v in (msg.headers() or [])}
                )
                
                if filter_key and filter_key not in kafka_msg.key_str:
                    continue
                if filter_value and filter_value not in kafka_msg.value_str:
                    continue
                
                if callback:
                    callback(kafka_msg)
                else:
                    yield kafka_msg
        finally:
            consumer.close()
    
    def produce_message(
        self,
        topic: str,
        value: str,
        key: Optional[str] = None,
        headers: Optional[dict[str, str]] = None,
        partition: Optional[int] = None,
    ) -> bool:
        if self._producer is None:
            self._producer = Producer(self._get_producer_config())
        
        def delivery_report(err, msg):
            if err is not None:
                print(f"Delivery failed: {err}")
            else:
                print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
        
        try:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8") if key else None,
                value=value.encode("utf-8"),
                headers=[(k, v.encode("utf-8")) for k, v in (headers or {}).items()],
                partition=partition,
                callback=delivery_report
            )
            self._producer.flush(timeout=5)
            return True
        except Exception as e:
            raise RuntimeError(f"Failed to produce message: {e}")
