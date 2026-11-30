import json

from kafka_health_check.checks import Thresholds, run_checks
from kafka_health_check.models import (
    ClusterSnapshot,
    ConsumerGroupInfo,
    PartitionInfo,
    PartitionLag,
    Severity,
    TopicInfo,
)
from kafka_health_check.report import overall_status, to_html, to_json, to_markdown

HEALTHY_BROKER_CONFIG = {
    "unclean.leader.election.enable": "false",
    "auto.create.topics.enable": "false",
    "default.replication.factor": "3",
    "min.insync.replicas": "2",
}


def balanced_topic(name, partitions=6, rf=3, min_isr="2", brokers=(1, 2, 3)):
    parts = []
    for i in range(partitions):
        replicas = [brokers[(i + j) % len(brokers)] for j in range(rf)]
        parts.append(PartitionInfo(name, i, replicas[0], replicas, list(replicas)))
    return TopicInfo(name, parts, config={"min.insync.replicas": min_isr})


def healthy_snapshot(**overrides):
    snap = ClusterSnapshot(
        bootstrap_servers="localhost:19092",
        cluster_id="test-cluster",
        brokers={1: "kafka-1:9092", 2: "kafka-2:9092", 3: "kafka-3:9092"},
        topics=[balanced_topic("__consumer_offsets", partitions=3), balanced_topic("orders")],
        broker_configs={b: dict(HEALTHY_BROKER_CONFIG) for b in (1, 2, 3)},
        consumer_groups=[
            ConsumerGroupInfo("billing", "STABLE", [PartitionLag("orders", 0, 95, 100)]),
        ],
        collected_at="2026-01-01T00:00:00+00:00",
    )
    for key, value in overrides.items():
        setattr(snap, key, value)
    return snap


def ids(findings, severity=None):
    return [f.check_id for f in findings if severity is None or f.severity == severity]


def test_healthy_cluster_has_no_findings():
    findings = run_checks(healthy_snapshot())
    assert findings == []
    assert overall_status(findings) == "HEALTHY"


def test_offline_partition_is_critical():
    snap = healthy_snapshot()
    snap.topic("orders").partitions[0].leader = -1
    snap.topic("orders").partitions[0].isr = []
    findings = run_checks(snap)
    assert "offline-partitions" in ids(findings, Severity.CRITICAL)


def test_under_replicated_partition_is_warning():
    snap = healthy_snapshot()
    p = snap.topic("orders").partitions[0]
    p.isr = p.replicas[:2]  # 2 of 3 in sync, min.insync.replicas=2 still satisfied
    findings = run_checks(snap)
    assert ids(findings) == ["under-replicated"]
    assert findings[0].severity == Severity.WARNING
    assert str(p.replicas[2]) in findings[0].detail


def test_below_min_isr_is_critical_and_not_double_reported():
    snap = healthy_snapshot()
    p = snap.topic("orders").partitions[0]
    p.isr = p.replicas[:1]
    findings = run_checks(snap)
    assert "under-min-isr" in ids(findings, Severity.CRITICAL)
    assert "under-replicated" not in ids(findings)


def test_broker_down_is_detected():
    snap = healthy_snapshot()
    del snap.brokers[3]
    del snap.broker_configs[3]
    for p in snap.all_partitions():
        p.isr = [r for r in p.isr if r != 3]
        if p.leader == 3:
            p.leader = p.isr[0]
    findings = run_checks(snap)
    missing = [f for f in findings if f.check_id == "missing-brokers"]
    assert len(missing) == 1
    assert missing[0].severity == Severity.CRITICAL
    assert missing[0].resource == "brokers:3"


def test_rf1_topic_is_warning():
    snap = healthy_snapshot()
    snap.topics.append(balanced_topic("payments", partitions=3, rf=1, min_isr="1"))
    findings = run_checks(snap)
    assert "replication-factor" in ids(findings, Severity.WARNING)


def test_min_isr_greater_than_rf_is_critical():
    snap = healthy_snapshot()
    snap.topic("orders").config["min.insync.replicas"] = "4"
    findings = run_checks(snap)
    assert ids(findings) == ["min-isr-config"]  # root cause reported once, not twice
    assert findings[0].severity == Severity.CRITICAL


def test_min_isr_equal_to_rf_is_warning():
    snap = healthy_snapshot()
    snap.topic("orders").config["min.insync.replicas"] = "3"
    assert "min-isr-config" in ids(run_checks(snap), Severity.WARNING)


def test_leader_skew_is_detected():
    snap = healthy_snapshot()
    for p in snap.topic("orders").partitions:
        p.leader = 1
    findings = run_checks(snap)
    assert "leader-balance" in ids(findings, Severity.WARNING)
    assert "preferred-leader" in ids(findings, Severity.INFO)


def test_consumer_lag_thresholds():
    t = Thresholds(lag_warning=1_000, lag_critical=10_000)
    snap = healthy_snapshot(consumer_groups=[
        ConsumerGroupInfo("slow", "STABLE", [PartitionLag("orders", 0, 0, 5_000)]),
        ConsumerGroupInfo("stuck", "STABLE", [PartitionLag("orders", 1, 0, 50_000)]),
        ConsumerGroupInfo("abandoned", "EMPTY", [PartitionLag("orders", 2, 0, 50_000)]),
    ])
    by_group = {f.resource: f.severity for f in run_checks(snap, t)}
    assert by_group["group:slow"] == Severity.WARNING
    assert by_group["group:stuck"] == Severity.CRITICAL
    assert by_group["group:abandoned"] == Severity.INFO


def test_broker_config_risks_and_drift():
    snap = healthy_snapshot()
    snap.broker_configs[2]["unclean.leader.election.enable"] = "true"
    snap.broker_configs[3]["auto.create.topics.enable"] = "true"
    findings = run_checks(snap)
    found = ids(findings)
    assert "unclean-leader-election" in found
    assert "auto-create-topics" in found
    drift = [f for f in findings if f.check_id == "config-drift"]
    assert {f.title for f in drift} == {
        "Inconsistent broker setting: unclean.leader.election.enable",
        "Inconsistent broker setting: auto.create.topics.enable",
    }


def test_single_broker_cluster():
    snap = ClusterSnapshot("localhost:9092", None, {1: "localhost:9092"}, [
        balanced_topic("orders", partitions=2, rf=1, min_isr="1", brokers=(1,)),
    ])
    findings = run_checks(snap)
    assert ids(findings) == ["single-broker"]


def test_reports_render():
    snap = healthy_snapshot()
    snap.topics.append(balanced_topic("payments", partitions=3, rf=1, min_isr="1"))
    findings = run_checks(snap)

    md = to_markdown(snap, findings)
    assert "# Kafka Health Check Report" in md
    assert "Overall status: WARNING" in md

    html = to_html(snap, findings)
    assert html.startswith("<!doctype html>")
    assert "topic:payments" in html

    data = json.loads(to_json(snap, findings))
    assert data["status"] == "WARNING"
    assert data["summary"]["WARNING"] >= 1
