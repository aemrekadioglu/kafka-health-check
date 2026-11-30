"""Health checks. Each check is a pure function: (snapshot, thresholds) -> findings."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from .models import ClusterSnapshot, Finding, PartitionInfo, Severity, to_int


@dataclass
class Thresholds:
    lag_warning: int = 10_000
    lag_critical: int = 100_000
    leader_skew_pct: float = 20.0


CheckFn = Callable[[ClusterSnapshot, Thresholds], "list[Finding]"]
CHECKS: list[CheckFn] = []

# Settings that should normally be identical on every broker.
CONSISTENCY_KEYS = (
    "auto.create.topics.enable",
    "compression.type",
    "default.replication.factor",
    "log.retention.bytes",
    "log.retention.hours",
    "log.retention.ms",
    "log.segment.bytes",
    "message.max.bytes",
    "min.insync.replicas",
    "num.io.threads",
    "num.network.threads",
    "num.partitions",
    "num.replica.fetchers",
    "unclean.leader.election.enable",
)


def check(fn: CheckFn) -> CheckFn:
    CHECKS.append(fn)
    return fn


def run_checks(snapshot: ClusterSnapshot, thresholds: Thresholds | None = None) -> list[Finding]:
    thresholds = thresholds or Thresholds()
    findings: list[tuple[int, Finding]] = []
    for order, fn in enumerate(CHECKS):
        findings.extend((order, f) for f in fn(snapshot, thresholds))
    # Most severe first; within a severity, root causes (registered first) before symptoms.
    findings.sort(key=lambda item: (item[1].severity.rank, item[0], item[1].resource))
    return [f for _, f in findings]


def _ids(values, limit: int = 10) -> str:
    values = sorted(values)
    shown = ", ".join(str(v) for v in values[:limit])
    if len(values) > limit:
        shown += f" (+{len(values) - limit} more)"
    return shown


def _by_topic(partitions: list[PartitionInfo]) -> dict[str, list[PartitionInfo]]:
    grouped: dict[str, list[PartitionInfo]] = defaultdict(list)
    for p in partitions:
        grouped[p.topic].append(p)
    return grouped


def _target_rf(snapshot: ClusterSnapshot) -> int:
    return min(3, len(snapshot.brokers))


# --------------------------------------------------------------------------- availability


@check
def missing_brokers(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    # Metadata only lists live brokers; replicas still reference the ones that are down.
    assigned = {r for p in snap.all_partitions() for r in p.replicas}
    missing = assigned - set(snap.brokers)
    if not missing:
        return []
    affected = sum(1 for p in snap.all_partitions() if missing & set(p.replicas))
    return [Finding(
        Severity.CRITICAL, "missing-brokers", "Brokers missing from the cluster",
        f"brokers:{_ids(missing)}",
        f"Broker(s) {_ids(missing)} hold partition replicas but are not registered in the "
        f"cluster (down or unreachable). {affected} partition(s) are affected.",
        "Check the broker process, its server.log and its connectivity to the controller "
        "quorum. Restart it if it crashed; investigate disk and memory first if it keeps "
        "crashing.",
    )]


@check
def offline_partitions(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    offline = [p for p in snap.all_partitions() if p.is_offline]
    findings = []
    for topic, parts in _by_topic(offline).items():
        replicas = {r for p in parts for r in p.replicas}
        findings.append(Finding(
            Severity.CRITICAL, "offline-partitions", "Offline partitions (no leader)",
            f"topic:{topic}",
            f"{len(parts)} partition(s) have no leader and are unavailable for reads and "
            f"writes: {_ids(p.partition for p in parts)}.",
            f"Bring the replica brokers ({_ids(replicas)}) back online. If those replicas are "
            "lost permanently, an unclean leader election is the last resort and loses data.",
        ))
    return findings


def _below_min_isr(snap: ClusterSnapshot) -> list[PartitionInfo]:
    result = []
    for topic in snap.topics:
        if topic.min_isr > topic.replication_factor:
            continue  # a config error, reported once by min_isr_config
        for p in topic.partitions:
            if not p.is_offline and len(p.isr) < topic.min_isr:
                result.append(p)
    return result


@check
def under_min_isr(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    findings = []
    for topic, parts in _by_topic(_below_min_isr(snap)).items():
        lagging = {r for p in parts for r in p.out_of_sync_replicas}
        min_isr = snap.topic(topic).min_isr
        findings.append(Finding(
            Severity.CRITICAL, "under-min-isr", "Partitions below min.insync.replicas",
            f"topic:{topic}",
            f"{len(parts)} partition(s) have fewer in-sync replicas than "
            f"min.insync.replicas={min_isr}: {_ids(p.partition for p in parts)}. "
            "Producers using acks=all are getting NotEnoughReplicas errors.",
            f"Restore the out-of-sync replicas on broker(s) {_ids(lagging)}: check that the "
            "brokers are up, then their disk, network and logs.",
        ))
    return findings


@check
def under_replicated(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    already_critical = {(p.topic, p.partition) for p in _below_min_isr(snap)}
    urp = [
        p for p in snap.all_partitions()
        if p.is_under_replicated and not p.is_offline
        and (p.topic, p.partition) not in already_critical
    ]
    findings = []
    for topic, parts in _by_topic(urp).items():
        lagging = {r for p in parts for r in p.out_of_sync_replicas}
        findings.append(Finding(
            Severity.WARNING, "under-replicated", "Under-replicated partitions",
            f"topic:{topic}",
            f"{len(parts)} partition(s) have out-of-sync replicas: "
            f"{_ids(p.partition for p in parts)}. Out-of-sync broker(s): {_ids(lagging)}.",
            "Check the listed brokers for disk I/O saturation, network problems, GC pauses or "
            "errors in server.log. Compare replica fetcher lag with replica.lag.time.max.ms.",
        ))
    return findings


@check
def cluster_size(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    if len(snap.brokers) == 1:
        return [Finding(
            Severity.WARNING, "single-broker", "Single-broker cluster",
            "cluster",
            "The cluster has only one broker, so any broker restart or failure is a full outage.",
            "Run at least 3 brokers for production workloads.",
        )]
    return []


# --------------------------------------------------------------------------- durability


@check
def replication_factor(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    findings = []
    target = _target_rf(snap)
    for topic in snap.topics:
        if topic.is_internal or not topic.partitions:
            continue
        rf = topic.replication_factor
        if rf == 1 and len(snap.brokers) > 1:
            findings.append(Finding(
                Severity.WARNING, "replication-factor", "Topic has no redundancy (RF=1)",
                f"topic:{topic.name}",
                "Replication factor is 1: losing a single broker or disk loses this data.",
                f"Increase the replication factor to {target} with kafka-reassign-partitions.sh.",
            ))
        elif 1 < rf < target:
            findings.append(Finding(
                Severity.INFO, "replication-factor", f"Low replication factor (RF={rf})",
                f"topic:{topic.name}",
                f"Replication factor {rf} cannot tolerate a broker failure while acks=all "
                "producers keep writing with min.insync.replicas=2.",
                f"Consider RF={target} for important data.",
            ))
    return findings


@check
def min_isr_config(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    findings = []
    for topic in snap.topics:
        if topic.is_internal or not topic.partitions:
            continue
        rf, min_isr = topic.replication_factor, topic.min_isr
        if min_isr > rf:
            findings.append(Finding(
                Severity.CRITICAL, "min-isr-config", "min.insync.replicas is higher than RF",
                f"topic:{topic.name}",
                f"min.insync.replicas={min_isr} but replication factor is {rf}: acks=all "
                "producers can never write to this topic.",
                f"Set min.insync.replicas to {max(rf - 1, 1)} or raise the replication factor.",
            ))
        elif min_isr == rf and rf > 1:
            findings.append(Finding(
                Severity.WARNING, "min-isr-config", "min.insync.replicas equals RF",
                f"topic:{topic.name}",
                f"min.insync.replicas={min_isr} and RF={rf}: a single broker restart (for "
                "example a rolling upgrade) blocks acks=all producers.",
                f"Set min.insync.replicas to {rf - 1}.",
            ))
        elif rf >= 3 and min_isr < 2:
            findings.append(Finding(
                Severity.WARNING, "min-isr-config", "Weak durability (min.insync.replicas=1)",
                f"topic:{topic.name}",
                f"RF={rf} but min.insync.replicas={min_isr}: acks=all writes can be acknowledged "
                "by a single replica and lost if that broker fails.",
                "Set min.insync.replicas=2 (topic or broker default).",
            ))
    return findings


@check
def topic_unclean_election(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    findings = []
    for topic in snap.topics:
        key = "unclean.leader.election.enable"
        if key in topic.overrides and topic.config.get(key, "").lower() == "true":
            findings.append(Finding(
                Severity.WARNING, "unclean-leader-election", "Unclean leader election enabled",
                f"topic:{topic.name}",
                "An out-of-sync replica may become leader, silently discarding acknowledged "
                "messages.",
                "Remove the topic override unless availability is explicitly preferred over "
                "durability for this topic.",
            ))
    return findings


@check
def consumer_offsets_topic(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    topic = snap.topic("__consumer_offsets")
    target = _target_rf(snap)
    if topic is None or not topic.partitions or len(snap.brokers) < 2:
        return []
    if topic.replication_factor < target:
        return [Finding(
            Severity.WARNING, "consumer-offsets-rf", "__consumer_offsets is under-replicated",
            "topic:__consumer_offsets",
            f"__consumer_offsets has RF={topic.replication_factor}; if a broker holding it "
            "fails, consumer groups cannot commit or fetch offsets.",
            f"Reassign __consumer_offsets to RF={target}.",
        )]
    return []


# --------------------------------------------------------------------------- balance


@check
def leader_balance(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    counts = snap.leader_counts()
    total, n = sum(counts.values()), len(counts)
    findings = []
    if n >= 2 and total >= n * 2:
        mean = total / n
        worst = max(counts, key=lambda b: abs(counts[b] - mean))
        skew = abs(counts[worst] - mean) / mean * 100
        if skew > t.leader_skew_pct:
            dist = ", ".join(f"broker {b}: {c}" for b, c in sorted(counts.items()))
            findings.append(Finding(
                Severity.WARNING, "leader-balance", "Partition leaders are unevenly distributed",
                "cluster",
                f"Broker {worst} deviates {skew:.0f}% from the average leader count "
                f"({mean:.1f}). Leaders per broker: {dist}.",
                "Run a preferred leader election (kafka-leader-election.sh --election-type "
                "PREFERRED --all-topic-partitions) and check auto.leader.rebalance.enable. If "
                "the skew persists, the replica assignment itself is unbalanced.",
            ))

    non_preferred = [
        p for p in snap.all_partitions()
        if p.leader >= 0 and p.replicas and p.leader != p.replicas[0]
    ]
    if non_preferred:
        findings.append(Finding(
            Severity.INFO, "preferred-leader", "Partitions not led by their preferred replica",
            "cluster",
            f"{len(non_preferred)} partition(s) are led by a non-preferred replica, usually "
            "after a broker restart.",
            "Run a preferred leader election to restore the intended load distribution.",
        ))
    return findings


# --------------------------------------------------------------------------- broker config


@check
def broker_config(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    if not snap.broker_configs:
        return []
    target = _target_rf(snap)
    unclean, auto_create, low_rf = [], [], []
    for broker, cfg in sorted(snap.broker_configs.items()):
        if cfg.get("unclean.leader.election.enable", "").lower() == "true":
            unclean.append(broker)
        if cfg.get("auto.create.topics.enable", "").lower() == "true":
            auto_create.append(broker)
        if target > 1 and to_int(cfg.get("default.replication.factor"), target) < target:
            low_rf.append(broker)

    findings = []
    if unclean:
        findings.append(Finding(
            Severity.WARNING, "unclean-leader-election", "Unclean leader election enabled",
            f"brokers:{_ids(unclean)}",
            "unclean.leader.election.enable=true lets out-of-sync replicas become leader, "
            "which silently loses acknowledged messages.",
            "Set unclean.leader.election.enable=false and enable it per topic only where "
            "availability matters more than durability.",
        ))
    if auto_create:
        findings.append(Finding(
            Severity.INFO, "auto-create-topics", "Automatic topic creation enabled",
            f"brokers:{_ids(auto_create)}",
            "auto.create.topics.enable=true: a typo in a client config silently creates a "
            "topic with default partitions and replication factor.",
            "Disable it and create topics explicitly (IaC, GitOps or a topic request process).",
        ))
    if low_rf:
        findings.append(Finding(
            Severity.WARNING, "default-replication-factor", "Low default replication factor",
            f"brokers:{_ids(low_rf)}",
            f"default.replication.factor is below {target}; topics created without an "
            "explicit RF will not survive a broker failure.",
            f"Set default.replication.factor={target}.",
        ))

    for key in CONSISTENCY_KEYS:
        values = {b: cfg[key] for b, cfg in snap.broker_configs.items() if key in cfg}
        if len(set(values.values())) > 1:
            dist = ", ".join(f"broker {b}={v}" for b, v in sorted(values.items()))
            findings.append(Finding(
                Severity.WARNING, "config-drift", f"Inconsistent broker setting: {key}",
                "cluster",
                f"Brokers disagree on {key}: {dist}.",
                "Align the setting across brokers (configuration management such as Ansible "
                "prevents this kind of drift).",
            ))
    return findings


# --------------------------------------------------------------------------- consumers


@check
def consumer_lag(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    findings = []
    for group in snap.consumer_groups:
        lag = group.total_lag
        if lag < t.lag_warning:
            continue
        top = ", ".join(
            f"{p.topic}[{p.partition}]={p.lag:,}" for p in group.top_partitions() if p.lag
        )
        inactive = group.state.upper() in ("EMPTY", "DEAD")
        if inactive:
            severity = Severity.INFO
            title = "Inactive consumer group with lag"
            recommendation = (
                "The group has no active members. If it is abandoned, delete it "
                "(kafka-consumer-groups.sh --delete --group ...); otherwise restart its consumers."
            )
        else:
            severity = Severity.CRITICAL if lag >= t.lag_critical else Severity.WARNING
            title = "High consumer lag"
            recommendation = (
                "Check whether consumers are healthy and keeping up: processing time per "
                "record, rebalances, max.poll.records, and whether the group has as many "
                "consumers as the topic has partitions."
            )
        findings.append(Finding(
            severity, "consumer-lag", title, f"group:{group.group_id}",
            f"Total lag is {lag:,} messages (state: {group.state}). Largest: {top}.",
            recommendation,
        ))
    return findings


# --------------------------------------------------------------------------- meta


@check
def collection_errors(snap: ClusterSnapshot, t: Thresholds) -> list[Finding]:
    if not snap.collection_errors:
        return []
    return [Finding(
        Severity.INFO, "collection-errors", "Some data could not be collected",
        "tool",
        f"{len(snap.collection_errors)} request(s) failed, so some checks may be incomplete. "
        f"First error: {snap.collection_errors[0]}",
        "Usually missing ACLs: the tool needs Describe on the cluster, topics and groups, and "
        "DescribeConfigs on the cluster and topics.",
    )]
