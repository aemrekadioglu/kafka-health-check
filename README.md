# kafka-health-check

[![CI](https://github.com/aemrekadioglu/kafka-health-check/actions/workflows/ci.yml/badge.svg)](https://github.com/aemrekadioglu/kafka-health-check/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

**A read-only health check for Apache Kafka clusters.** Point it at a cluster and get a
prioritized report covering what is wrong, why it matters, and how to fix it.

It catches the problems that usually show up during an incident: under-replicated partitions,
topics that cannot survive a broker failure, risky broker settings, configuration drift between
brokers, unbalanced leaders and consumer groups that are falling behind.

Real output from the bundled demo cluster with one broker stopped:

```text
Kafka Health Check: localhost:19092
  2 brokers, 5 topics, 65 partitions, 1 consumer groups
  Status: CRITICAL  CRITICAL=4  WARNING=6  INFO=3

  [CRITICAL] Brokers missing from the cluster  (brokers:3)
  [CRITICAL] Offline partitions (no leader)  (topic:payments)
  [CRITICAL] Partitions below min.insync.replicas  (topic:inventory)
  [CRITICAL] min.insync.replicas is higher than RF  (topic:payments)
  [WARNING ] Under-replicated partitions  (topic:__consumer_offsets)
  [WARNING ] Under-replicated partitions  (topic:clickstream)
  [WARNING ] Under-replicated partitions  (topic:orders)
  [WARNING ] Topic has no redundancy (RF=1)  (topic:payments)
  [WARNING ] min.insync.replicas equals RF  (topic:inventory)
  [WARNING ] Unclean leader election enabled  (topic:clickstream)
  [INFO    ] Partitions not led by their preferred replica  (cluster)
  [INFO    ] Automatic topic creation enabled  (brokers:1, 2)
  [INFO    ] Inactive consumer group with lag  (group:billing-service)
```

Reports are written as **HTML** (to share with a team), **Markdown** (for tickets and wikis)
and **JSON** (for automation). See the full sample reports in [`examples/`](examples/).

![HTML report](docs/report-screenshot.png)

## Why

- **Safe for production.** It only uses read-only Admin API calls (Metadata, DescribeConfigs,
  ListConsumerGroups, ListOffsets) and never changes anything.
- **Actionable.** Every finding includes a concrete recommendation, not just a metric.
- **Uses the standard Kafka protocol.** Built for Apache Kafka, Confluent Platform and Cloudera
  (CDP) Kafka, with PLAINTEXT, SSL, SASL/SCRAM or Kerberos.
- **Automation-friendly.** `--fail-on warning|critical` sets the exit code, so you can run it
  from cron, CI or a monitoring job.

## Checks

| Area | Check | Severity |
|---|---|---|
| Availability | Brokers that hold replicas but are down or unreachable | Critical |
| Availability | Offline partitions (no leader) | Critical |
| Availability | Partitions below `min.insync.replicas` (acks=all writes failing) | Critical |
| Availability | Under-replicated partitions, with the lagging brokers named | Warning |
| Availability | Single-broker cluster | Warning |
| Durability | Topics with replication factor 1 / below 3 | Warning / Info |
| Durability | `min.insync.replicas` greater than, equal to, or too low for RF | Critical / Warning |
| Durability | Unclean leader election enabled (broker or topic) | Warning |
| Durability | `__consumer_offsets` replication factor | Warning |
| Durability | Low `default.replication.factor` | Warning |
| Balance | Partition leader skew across brokers | Warning |
| Balance | Partitions not led by their preferred replica | Info |
| Configuration | Setting drift between brokers (retention, threads, message size, ...) | Warning |
| Configuration | `auto.create.topics.enable=true` | Info |
| Consumers | Consumer group lag over configurable thresholds | Warning / Critical |
| Consumers | Inactive groups that still hold lag | Info |

## Quick start

```bash
pip install git+https://github.com/aemrekadioglu/kafka-health-check.git

kafka-health-check --bootstrap-servers kafka1:9092,kafka2:9092
```

Reports are written to `./reports/`.

### Secured clusters

Put client settings in a properties file using
[librdkafka property names](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
(see [`examples/client.properties.example`](examples/client.properties.example)):

```bash
kafka-health-check -b kafka1:9093 --command-config client.properties
```

The principal needs `Describe` on the cluster, topics and groups and `DescribeConfigs` on the
cluster and topics.

### Options

```text
-b, --bootstrap-servers   Broker list (required)
-c, --command-config      Client properties file (SSL / SASL / Kerberos)
-o, --output-dir          Report directory (default: reports)
-f, --format              md,html,json (default: all)
--lag-warning             Consumer lag warning threshold (default: 10000)
--lag-critical            Consumer lag critical threshold (default: 100000)
--leader-skew-pct         Allowed leader imbalance per broker in % (default: 20)
--skip-consumer-groups    Skip offset collection on very large clusters
--fail-on                 critical | warning | never (default: critical)
```

Exit codes: `0` no findings at the `--fail-on` level, `1` findings at that level, `2` error.

## Try it locally

A 3-broker KRaft cluster and a script that creates realistic problems are included:

```bash
git clone https://github.com/aemrekadioglu/kafka-health-check.git
cd kafka-health-check
pip install -e ".[dev]"

docker compose -f docker/docker-compose.yml up -d
python scripts/create_demo_scenarios.py -b localhost:19092
kafka-health-check -b localhost:19092

# Take a broker down and run it again to see under-replicated partitions
docker compose -f docker/docker-compose.yml stop kafka-3
kafka-health-check -b localhost:19092
```

## Development

The collector turns cluster metadata into a plain `ClusterSnapshot`, and each check is a
pure function of that snapshot. This makes checks easy to add and test without a running
cluster.

```text
kafka_health_check/
  collector.py   read-only Admin API calls -> ClusterSnapshot
  checks.py      one function per check, registered with @check
  report.py      Markdown / HTML / JSON / console output
  cli.py         argument parsing and exit codes
```

```bash
pytest -q
ruff check .
```

## Roadmap

- Disk usage per log directory and partition size skew
- JMX / Prometheus metrics (request latency, ISR shrink rate, network handler idle %)
- Partition count and segment size recommendations
- ZooKeeper-based cluster checks (for legacy clusters)

## Need a hand with your Kafka platform?

I'm a big data platform engineer working with Kafka, Hadoop/Cloudera, Spark and Kubernetes in
production. I offer fixed-price **Kafka health checks**, performance tuning, upgrades and
operational support.
Get in touch via [GitHub](https://github.com/aemrekadioglu) <!-- add Upwork / LinkedIn links -->.

## License

MIT
