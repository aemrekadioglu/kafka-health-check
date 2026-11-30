# Kafka Health Check Report

**Overall status: CRITICAL** · 🔴 CRITICAL: 4 · 🟡 WARNING: 6 · 🔵 INFO: 3

## Cluster overview

| | |
|---|---|
| Cluster ID | 4L6g3nShT-eMCtK--X86sw |
| Bootstrap servers | localhost:19092 |
| Brokers | 2 |
| Topics | 5 (1 internal) |
| Partitions | 65 |
| Consumer groups | 1 |
| Collected at (UTC) | 2026-11-30T12:42:16+00:00 |

### Brokers

| Broker | Address | Partition leaders |
|---|---|---|
| 1 | localhost:19092 | 35 |
| 2 | localhost:29092 | 29 |

## Findings

### 🔴 CRITICAL: Brokers missing from the cluster

- **Resource:** `brokers:3`
- **Check:** `missing-brokers`
- **What we found:** Broker(s) 3 hold partition replicas but are not registered in the cluster (down or unreachable). 63 partition(s) are affected.
- **Recommendation:** Check the broker process, its server.log and its connectivity to the controller quorum. Restart it if it crashed; investigate disk and memory first if it keeps crashing.

### 🔴 CRITICAL: Offline partitions (no leader)

- **Resource:** `topic:payments`
- **Check:** `offline-partitions`
- **What we found:** 1 partition(s) have no leader and are unavailable for reads and writes: 1.
- **Recommendation:** Bring the replica brokers (3) back online. If those replicas are lost permanently, an unclean leader election is the last resort and loses data.

### 🔴 CRITICAL: Partitions below min.insync.replicas

- **Resource:** `topic:inventory`
- **Check:** `under-min-isr`
- **What we found:** 3 partition(s) have fewer in-sync replicas than min.insync.replicas=3: 0, 1, 2. Producers using acks=all are getting NotEnoughReplicas errors.
- **Recommendation:** Restore the out-of-sync replicas on broker(s) 3: check that the brokers are up, then their disk, network and logs.

### 🔴 CRITICAL: min.insync.replicas is higher than RF

- **Resource:** `topic:payments`
- **Check:** `min-isr-config`
- **What we found:** min.insync.replicas=2 but replication factor is 1: acks=all producers can never write to this topic.
- **Recommendation:** Set min.insync.replicas to 1 or raise the replication factor.

### 🟡 WARNING: Under-replicated partitions

- **Resource:** `topic:__consumer_offsets`
- **Check:** `under-replicated`
- **What we found:** 50 partition(s) have out-of-sync replicas: 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 (+40 more). Out-of-sync broker(s): 3.
- **Recommendation:** Check the listed brokers for disk I/O saturation, network problems, GC pauses or errors in server.log. Compare replica fetcher lag with replica.lag.time.max.ms.

### 🟡 WARNING: Under-replicated partitions

- **Resource:** `topic:clickstream`
- **Check:** `under-replicated`
- **What we found:** 3 partition(s) have out-of-sync replicas: 0, 1, 2. Out-of-sync broker(s): 3.
- **Recommendation:** Check the listed brokers for disk I/O saturation, network problems, GC pauses or errors in server.log. Compare replica fetcher lag with replica.lag.time.max.ms.

### 🟡 WARNING: Under-replicated partitions

- **Resource:** `topic:orders`
- **Check:** `under-replicated`
- **What we found:** 6 partition(s) have out-of-sync replicas: 0, 1, 2, 3, 4, 5. Out-of-sync broker(s): 3.
- **Recommendation:** Check the listed brokers for disk I/O saturation, network problems, GC pauses or errors in server.log. Compare replica fetcher lag with replica.lag.time.max.ms.

### 🟡 WARNING: Topic has no redundancy (RF=1)

- **Resource:** `topic:payments`
- **Check:** `replication-factor`
- **What we found:** Replication factor is 1: losing a single broker or disk loses this data.
- **Recommendation:** Increase the replication factor to 2 with kafka-reassign-partitions.sh.

### 🟡 WARNING: min.insync.replicas equals RF

- **Resource:** `topic:inventory`
- **Check:** `min-isr-config`
- **What we found:** min.insync.replicas=3 and RF=3: a single broker restart (for example a rolling upgrade) blocks acks=all producers.
- **Recommendation:** Set min.insync.replicas to 2.

### 🟡 WARNING: Unclean leader election enabled

- **Resource:** `topic:clickstream`
- **Check:** `unclean-leader-election`
- **What we found:** An out-of-sync replica may become leader, silently discarding acknowledged messages.
- **Recommendation:** Remove the topic override unless availability is explicitly preferred over durability for this topic.

### 🔵 INFO: Partitions not led by their preferred replica

- **Resource:** `cluster`
- **Check:** `preferred-leader`
- **What we found:** 20 partition(s) are led by a non-preferred replica, usually after a broker restart.
- **Recommendation:** Run a preferred leader election to restore the intended load distribution.

### 🔵 INFO: Automatic topic creation enabled

- **Resource:** `brokers:1, 2`
- **Check:** `auto-create-topics`
- **What we found:** auto.create.topics.enable=true: a typo in a client config silently creates a topic with default partitions and replication factor.
- **Recommendation:** Disable it and create topics explicitly (IaC, GitOps or a topic request process).

### 🔵 INFO: Inactive consumer group with lag

- **Resource:** `group:billing-service`
- **Check:** `consumer-lag`
- **What we found:** Total lag is 17,800 messages (state: EMPTY). Largest: orders[2]=12,400, orders[5]=5,400.
- **Recommendation:** The group has no active members. If it is abandoned, delete it (kafka-consumer-groups.sh --delete --group ...); otherwise restart its consumers.

## Consumer groups (top 10 by lag)

| Group | State | Partitions | Total lag |
|---|---|---|---|
| billing-service | EMPTY | 2 | 17,800 |

_Generated by kafka-health-check v0.1.0_
