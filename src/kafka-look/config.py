"""Configuration management for kafka-look."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import toml


@dataclass
class KafkaConfig:
    bootstrap_servers: str = "localhost:9092"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = "PLAIN"
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    ssl_ca_location: Optional[str] = None
    group_id: str = "kafka-look"
    auto_offset_reset: str = "earliest"


@dataclass
class AppConfig:
    config_file: Path = Path.home() / ".config" / "kafka-look" / "config.toml"
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    theme: str = "nord"
    max_messages: int = 1000
    message_display_lines: int = 20


_config: Optional[AppConfig] = None


def load_config(config_path: Optional[Path] = None) -> AppConfig:
    global _config
    
    config = AppConfig()
    
    if config_path:
        config.config_file = config_path
    
    if config.config_file.exists():
        try:
            data = toml.load(config.config_file)
            if "kafka" in data:
                kafka_data = data["kafka"]
                config.kafka.bootstrap_servers = kafka_data.get("bootstrap_servers", config.kafka.bootstrap_servers)
                config.kafka.security_protocol = kafka_data.get("security_protocol", config.kafka.security_protocol)
                config.kafka.sasl_mechanism = kafka_data.get("sasl_mechanism", config.kafka.sasl_mechanism)
                config.kafka.sasl_username = kafka_data.get("sasl_username")
                config.kafka.sasl_password = kafka_data.get("sasl_password")
                config.kafka.ssl_ca_location = kafka_data.get("ssl_ca_location")
                config.kafka.group_id = kafka_data.get("group_id", config.kafka.group_id)
                config.kafka.auto_offset_reset = kafka_data.get("auto_offset_reset", config.kafka.auto_offset_reset)
            
            if "app" in data:
                app_data = data["app"]
                config.theme = app_data.get("theme", config.theme)
                config.max_messages = app_data.get("max_messages", config.max_messages)
                config.message_display_lines = app_data.get("message_display_lines", config.message_display_lines)
        except Exception as e:
            print(f"Warning: Failed to load config: {e}")
    
    _config = config
    return config


def get_config() -> AppConfig:
    global _config
    if _config is None:
        _config = load_config()
    return _config
