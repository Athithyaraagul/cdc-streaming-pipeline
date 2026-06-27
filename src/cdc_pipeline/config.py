"""
config.py

Centralized, environment-overridable configuration. Twelve-factor style:
everything that differs between local/docker/cloud comes from env vars, with
defaults that match the docker-compose stack so it runs out of the box.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    kafka_bootstrap_servers: str
    kafka_topic: str
    checkpoint_location: str
    dim_table_path: str
    starting_offsets: str
    max_offsets_per_trigger: int
    trigger_interval: str

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        return cls(
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            # Debezium topic naming: <connector-name>.<schema>.<table>
            kafka_topic=os.environ.get("KAFKA_TOPIC", "dbserver1.inventory.customers"),
            checkpoint_location=os.environ.get("CHECKPOINT_LOCATION", "/data/checkpoints/customers_scd2"),
            dim_table_path=os.environ.get("DIM_TABLE_PATH", "/data/delta/dim_customer"),
            starting_offsets=os.environ.get("STARTING_OFFSETS", "earliest"),
            max_offsets_per_trigger=int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "1000")),
            trigger_interval=os.environ.get("TRIGGER_INTERVAL", "10 seconds"),
        )
