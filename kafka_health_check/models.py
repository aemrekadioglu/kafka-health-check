"""Plain data structures shared by the collector, the checks and the reports.

The collector turns live cluster metadata into a ``ClusterSnapshot``; every check is a
pure function of that snapshot. This keeps the checks unit-testable without a cluster.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Severity(str, Enum):
    CRITICAL = "CRITICAL"
    WARNING = "WARNING"
    INFO = "INFO"

    @property
    def rank(self) -> int:
        return {"CRITICAL": 0, "WARNING": 1, "INFO": 2}[self.value]


@dataclass
class PartitionInfo:
    topic: str
    partition: int
    leader: int
    replicas: list[int]
    isr: list[int]

    @property
    def is_offline(self) -> bool:
        return self.leader < 0

    @property
    def is_under_replicated(self) -> bool:
        return len(self.isr) < len(self.replicas)

    @property
    def out_of_sync_replicas(self) -> list[int]:
        return [r for r in self.replicas if r not in self.isr]


@dataclass
class TopicInfo:
    name: str
    partitions: list[PartitionInfo]
    # Effective topic config (includes values inherited from broker defaults).
    config: dict[str, str] = field(default_factory=dict)
    # Keys explicitly overridden on the topic itself.
    overrides: set[str] = field(default_factory=set)

    @property
    def is_internal(self) -> bool:
        return self.name.startswith("__")

    @property
    def replication_factor(self) -> int:
        return max((len(p.replicas) for p in self.partitions), default=0)

    @property
    def min_isr(self) -> int:
        return to_int(self.config.get("min.insync.replicas"), 1)


@dataclass
class PartitionLag:
    topic: str
    partition: int
    committed: int
    end_offset: int

    @property
    def lag(self) -> int:
        return max(self.end_offset - self.committed, 0)


@dataclass
class ConsumerGroupInfo:
    group_id: str
    state: str
    partitions: list[PartitionLag] = field(default_factory=list)

    @property
    def total_lag(self) -> int:
        return sum(p.lag for p in self.partitions)

    def top_partitions(self, n: int = 3) -> list[PartitionLag]:
        return sorted(self.partitions, key=lambda p: p.lag, reverse=True)[:n]


@dataclass
class ClusterSnapshot:
    bootstrap_servers: str
    cluster_id: str | None
    brokers: dict[int, str]
    topics: list[TopicInfo]
    broker_configs: dict[int, dict[str, str]] = field(default_factory=dict)
    consumer_groups: list[ConsumerGroupInfo] = field(default_factory=list)
    collection_errors: list[str] = field(default_factory=list)
    collected_at: str = ""

    @property
    def partition_count(self) -> int:
        return sum(len(t.partitions) for t in self.topics)

    def all_partitions(self) -> list[PartitionInfo]:
        return [p for t in self.topics for p in t.partitions]

    def topic(self, name: str) -> TopicInfo | None:
        return next((t for t in self.topics if t.name == name), None)

    def leader_counts(self) -> dict[int, int]:
        counts = {b: 0 for b in self.brokers}
        for p in self.all_partitions():
            if p.leader >= 0:
                counts[p.leader] = counts.get(p.leader, 0) + 1
        return counts


@dataclass
class Finding:
    severity: Severity
    check_id: str
    title: str
    resource: str
    detail: str
    recommendation: str

    def to_dict(self) -> dict[str, str]:
        return {
            "severity": self.severity.value,
            "check_id": self.check_id,
            "title": self.title,
            "resource": self.resource,
            "detail": self.detail,
            "recommendation": self.recommendation,
        }


def to_int(value: str | None, default: int) -> int:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default
