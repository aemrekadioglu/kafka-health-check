"""Reads cluster metadata, configs and consumer offsets into a ClusterSnapshot.

Only read-only Admin API calls are used; the tool never changes the cluster.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import (
    AdminClient,
    ConfigResource,
    ConfigSource,
    OffsetSpec,
    ResourceType,
)

from .models import (
    ClusterSnapshot,
    ConsumerGroupInfo,
    PartitionInfo,
    PartitionLag,
    TopicInfo,
)


def parse_properties(path: str | Path) -> dict[str, str]:
    """Parse a key=value client config file (librdkafka property names)."""
    conf: dict[str, str] = {}
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", "!")):
            continue
        sep = min((i for i in (line.find("="), line.find(":")) if i > 0), default=-1)
        if sep < 0:
            raise ValueError(f"Invalid line in {path}: {raw!r}")
        conf[line[:sep].strip()] = line[sep + 1:].strip()
    return conf


def collect(conf: dict[str, str], timeout: float = 15.0, include_groups: bool = True) -> ClusterSnapshot:
    admin = AdminClient(conf)
    errors: list[str] = []

    metadata = admin.list_topics(timeout=timeout)  # raises KafkaException if unreachable
    brokers = {b.id: f"{b.host}:{b.port}" for b in metadata.brokers.values()}

    topics: list[TopicInfo] = []
    for name, tmd in metadata.topics.items():
        if tmd.error is not None:
            errors.append(f"metadata for topic {name}: {tmd.error}")
            continue
        partitions = [
            PartitionInfo(name, p.id, p.leader, list(p.replicas), list(p.isrs))
            for p in sorted(tmd.partitions.values(), key=lambda p: p.id)
        ]
        topics.append(TopicInfo(name=name, partitions=partitions))
    topics.sort(key=lambda t: t.name)

    topic_configs = _describe_configs(
        admin, [ConfigResource(ResourceType.TOPIC, t.name) for t in topics], timeout, errors
    )
    for topic in topics:
        entries = topic_configs.get(topic.name, {})
        topic.config = {k: e.value for k, e in entries.items() if e.value is not None}
        topic.overrides = {k for k, e in entries.items() if _is_topic_override(e)}

    broker_configs: dict[int, dict[str, str]] = {}
    for broker_id in sorted(brokers):
        # librdkafka allows at most one BROKER resource per DescribeConfigs request.
        result = _describe_configs(
            admin, [ConfigResource(ResourceType.BROKER, str(broker_id))], timeout, errors
        )
        entries = result.get(str(broker_id))
        if entries:
            broker_configs[broker_id] = {
                k: e.value for k, e in entries.items() if e.value is not None
            }

    groups = _collect_consumer_groups(admin, timeout, errors) if include_groups else []

    return ClusterSnapshot(
        bootstrap_servers=conf.get("bootstrap.servers", ""),
        cluster_id=getattr(metadata, "cluster_id", None),
        brokers=brokers,
        topics=topics,
        broker_configs=broker_configs,
        consumer_groups=groups,
        collection_errors=errors,
        collected_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
    )


def _is_topic_override(entry) -> bool:
    # ConfigEntry.source is a plain int in confluent-kafka, not a ConfigSource member.
    try:
        return ConfigSource(entry.source) == ConfigSource.DYNAMIC_TOPIC_CONFIG
    except ValueError:
        return False


def _describe_configs(admin, resources, timeout, errors) -> dict:
    if not resources:
        return {}
    out = {}
    futures = admin.describe_configs(resources, request_timeout=timeout)
    for resource, future in futures.items():
        try:
            out[resource.name] = future.result()
        except Exception as exc:  # noqa: BLE001 - report and continue with partial data
            errors.append(f"describe configs for {resource.restype} {resource.name}: {exc}")
    return out


def _collect_consumer_groups(admin, timeout, errors) -> list[ConsumerGroupInfo]:
    try:
        listing = admin.list_consumer_groups(request_timeout=timeout).result()
    except Exception as exc:  # noqa: BLE001
        errors.append(f"list consumer groups: {exc}")
        return []
    for err in listing.errors:
        errors.append(f"list consumer groups: {err}")

    committed: dict[str, list[tuple[str, int, int]]] = {}
    states: dict[str, str] = {}
    for listing_entry in listing.valid:
        gid = listing_entry.group_id
        states[gid] = getattr(listing_entry.state, "name", str(listing_entry.state))
        try:
            # list_consumer_group_offsets accepts a single group per call.
            future = admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(gid)], request_timeout=timeout
            )[gid]
            result = future.result()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"offsets for group {gid}: {exc}")
            continue
        committed[gid] = [
            (tp.topic, tp.partition, tp.offset)
            for tp in (result.topic_partitions or [])
            if tp.offset >= 0
        ]

    wanted = {(t, p) for rows in committed.values() for t, p, _ in rows}
    end_offsets = _end_offsets(admin, wanted, timeout, errors)

    groups = []
    for gid in sorted(states):
        lags = [
            PartitionLag(t, p, offset, end_offsets[(t, p)])
            for t, p, offset in committed.get(gid, [])
            if (t, p) in end_offsets
        ]
        groups.append(ConsumerGroupInfo(gid, states[gid], sorted(lags, key=lambda x: (x.topic, x.partition))))
    return groups


def _end_offsets(admin, partitions, timeout, errors) -> dict[tuple[str, int], int]:
    if not partitions:
        return {}
    request = {TopicPartition(t, p): OffsetSpec.latest() for t, p in partitions}
    try:
        futures = admin.list_offsets(request, request_timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        errors.append(f"list end offsets: {exc}")
        return {}
    out = {}
    for tp, future in futures.items():
        try:
            out[(tp.topic, tp.partition)] = future.result().offset
        except Exception as exc:  # noqa: BLE001
            errors.append(f"end offset for {tp.topic}[{tp.partition}]: {exc}")
    return out
