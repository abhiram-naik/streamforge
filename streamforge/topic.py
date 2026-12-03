"""A topic is a named set of partitions that share one configuration."""

from __future__ import annotations

import json
import os
import re
import shutil
from dataclasses import asdict
from pathlib import Path

from .errors import InvalidRequest, PartitionNotFound
from .log import LogConfig, PartitionLog

TOPIC_NAME = re.compile(r"^[A-Za-z0-9._-]{1,100}$")
MAX_PARTITIONS = 64


def validate_topic_name(name: str) -> None:
    if not TOPIC_NAME.match(name) or name in {".", ".."}:
        raise InvalidRequest(
            "topic names must be 1-100 characters of letters, digits, '.', '_' or '-'"
        )


class Topic:
    META_FILE = "topic.json"

    def __init__(self, directory: Path, name: str, num_partitions: int, config: LogConfig) -> None:
        self.directory = directory
        self.name = name
        self.config = config
        self.partitions = [
            PartitionLog(directory / str(p), config) for p in range(num_partitions)
        ]

    # ----------------------------------------------------------- persistence
    @classmethod
    def create(cls, directory: Path, name: str, num_partitions: int, config: LogConfig) -> Topic:
        validate_topic_name(name)
        if not 1 <= num_partitions <= MAX_PARTITIONS:
            raise InvalidRequest(f"partitions must be between 1 and {MAX_PARTITIONS}")
        directory.mkdir(parents=True, exist_ok=False)
        meta = {"name": name, "partitions": num_partitions, "config": asdict(config)}
        tmp = directory / (cls.META_FILE + ".tmp")
        tmp.write_text(json.dumps(meta, indent=2))
        os.replace(tmp, directory / cls.META_FILE)  # atomic: never a half-written file
        return cls(directory, name, num_partitions, config)

    @classmethod
    def load(cls, directory: Path) -> Topic:
        meta = json.loads((directory / cls.META_FILE).read_text())
        return cls(directory, meta["name"], meta["partitions"], LogConfig(**meta["config"]))

    def delete(self) -> None:
        self.close()
        shutil.rmtree(self.directory, ignore_errors=True)

    def close(self) -> None:
        for p in self.partitions:
            p.close()

    # ---------------------------------------------------------------- access
    @property
    def num_partitions(self) -> int:
        return len(self.partitions)

    def partition(self, index: int) -> PartitionLog:
        if not 0 <= index < len(self.partitions):
            raise PartitionNotFound(
                f"topic '{self.name}' has partitions 0..{len(self.partitions) - 1}, not {index}"
            )
        return self.partitions[index]

    def describe(self) -> dict:
        parts = []
        for i, p in enumerate(self.partitions):
            parts.append(
                {
                    "partition": i,
                    "log_start_offset": p.log_start_offset,
                    "log_end_offset": p.next_offset,
                    "segments": len(p.segments),
                    "size_bytes": p.size_bytes,
                }
            )
        return {
            "name": self.name,
            "partitions": self.num_partitions,
            "config": asdict(self.config),
            "partition_details": parts,
            "total_records": sum(x["log_end_offset"] - x["log_start_offset"] for x in parts),
        }
