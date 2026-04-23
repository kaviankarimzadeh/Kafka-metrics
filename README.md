# Kafka Metrics — Local Kafka Cluster + Monitoring Stack

A 3-broker Apache Kafka 4.x cluster running in **KRaft mode** (no ZooKeeper),
with full Prometheus + Grafana observability via the **JMX exporter Java agent**.

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  Host machine                                                    │
│                                                                  │
│  localhost:9092 ──► kafka1 (broker+controller)                  │
│  localhost:9094 ──► kafka2 (broker+controller)                  │
│  localhost:9096 ──► kafka3 (broker+controller)                  │
│                                                                  │
│  localhost:8080 ──► Kafka UI      (topic/consumer management)   │
│  localhost:9090 ──► Prometheus    (metrics store + alerts)      │
│  localhost:3000 ──► Grafana       (dashboards)                  │
│  localhost:9308 ──► kafka-exporter (consumer lag metrics)       │
└──────────────────────────────────────────────────────────────────┘
                   Internal network (kafka-net)
        kafka1:29092   kafka2:29092   kafka3:29092
            │               │               │
            └───────────────┴───────────────┘
               KRaft Raft quorum (:9093 each)
               JMX exporter     (:7071 each) ◄─┐
                                                 ├── Prometheus
               kafka-exporter   (:9308)      ◄─┘
```

### How metrics flow

```
Kafka JVM (per broker)
  └── jmx_prometheus_javaagent.jar  port 7071
        └── broker metrics (throughput, latency, ISR, JVM GC…)
              └── Prometheus scrapes every 10s

kafka-exporter (separate container)                port 9308
  └── connects as Kafka client to all 3 brokers
        └── reads __consumer_offsets topic
              └── consumer group lag per partition
                    └── Prometheus scrapes every 15s

Both → Grafana dashboards + alert rules
```

**Two exporters are needed** because they cover fundamentally different layers:

| Exporter | What it sees | Source |
|---|---|---|
| **JMX exporter** (inside broker JVM) | Broker internals: request rates, ISR count, log sizes, GC, JVM heap | JMX MBeans |
| **kafka-exporter** (separate container) | Consumer group lag, committed offsets, topic partition offsets | Kafka `__consumer_offsets` topic |

## Prerequisites

- Docker Engine 24+ and Docker Compose v2
- `curl` (for JAR download via `make`)
- ~5 GB free RAM (3 × 1 GB brokers + Prometheus + Grafana)

## Quick Start

```bash
# 1. Download the JMX exporter JAR (once; stored in jmx-exporter/, not in git)
make download-jmx-exporter

# 2. Start everything
docker compose up -d

# 3. Check health
docker compose ps

# 4. Open the UIs
open http://localhost:8080   # Kafka UI
open http://localhost:9090   # Prometheus
open http://localhost:3000   # Grafana (admin / admin)
```

## Grafana Dashboards

Grafana is pre-wired to Prometheus. Import one of these community dashboards:

| Dashboard ID | Name | Notes |
|---|---|---|
| **7589** | Kafka Exporter Overview | Recommended — works directly with JMX exporter |
| **721** | Kafka Overview | Alternative with different layout |

Steps: Grafana → Dashboards → Import → enter ID → select "Prometheus" datasource → Import.

## Verifying Metrics

### Check the /metrics endpoint directly

```bash
# From inside the Docker network:
docker exec kafka1 wget -qO- http://localhost:7071/metrics | grep kafka_server | head -20

# From the host (broker metrics exposed internally only — use docker exec)
```

### Check Prometheus is scraping

```bash
# All three brokers should show health=up
curl -s http://localhost:9090/api/v1/targets | python3 -m json.tool | grep -A3 '"job": "kafka"'
```

### Example key metrics to query in Prometheus

**Broker metrics** (from JMX exporter):

| PromQL | What it shows |
|---|---|
| `kafka_server_replicamanager_underreplicatedpartitions_value` | Under-replicated partitions (should be 0) |
| `kafka_controller_kafkacontroller_activecontrollercount_value` | Active controller count (should be 1) |
| `kafka_network_requestmetrics_totaltimems_99thpercentile{request="Produce"}` | 99th percentile produce latency |
| `rate(kafka_server_brokertopicmetrics_messagesinpersec_count[5m])` | Messages ingested per second |
| `kafka_server_brokertopicmetrics_bytesinpersec_count` | Bytes in per second |

**Consumer lag metrics** (from kafka-exporter):

| PromQL | What it shows |
|---|---|
| `kafka_consumergroup_lag` | Lag per consumer group / topic / partition |
| `sum(kafka_consumergroup_lag) by (consumergroup, topic)` | Total lag per group+topic |
| `kafka_consumergroup_current_offset` | Last committed offset per partition |
| `kafka_topic_partition_current_offset` | Latest broker offset per partition |
| `kafka_topic_partitions` | Number of partitions per topic |

## Kafka Operations

> **Important:** All Kafka CLI tools must be prefixed with `env KAFKA_OPTS=''` when
> run inside a broker container. Because `KAFKA_OPTS` is set to load the JMX exporter
> agent, running any CLI tool without unsetting it will try to bind port 7071 (already
> in use by the broker) and immediately exit with `Address in use`.

### Create a topic

```bash
docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --create --topic my-topic \
  --partitions 6 --replication-factor 3
```

### List / describe topics

```bash
docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --list

docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --describe --topic my-topic
```

### Produce / consume messages

```bash
# Use the INTERNAL listener (kafka1:29092) when running inside a container.
# Using localhost:9092 triggers warnings because EXTERNAL listeners advertise
# the host address, which is unreachable from within the Docker network.
docker exec -it kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --topic my-topic

docker exec -it kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --topic my-topic --from-beginning
```

Or connect directly from the host using `kcat` (no warnings, full cluster visibility):

```bash
# brew install kcat
echo "hello" | kcat -P -b localhost:9092,localhost:9094,localhost:9096 -t my-topic
kcat -C -b localhost:9092,localhost:9094,localhost:9096 -t my-topic -o beginning
```

### Check KRaft quorum

```bash
docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka1:29092 describe --status
```

## Configuration

All tuneable values live in `.env`:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_CLUSTER_ID` | (generated) | Must be identical on all brokers |
| `KAFKA_IMAGE` | `apache/kafka:4.2.0` | Kafka image tag |
| `KAFKA_HEAP_OPTS` | `-Xms1G -Xmx1G` | JVM heap per broker |
| `KAFKA_LOG_RETENTION_HOURS` | `168` (7 days) | Message retention |
| `KAFKA_NUM_PARTITIONS` | `6` | Default partitions for new topics |
| `JMX_EXPORTER_VERSION` | `1.5.0` | JMX exporter JAR version |
| `KAFKA_EXPORTER_IMAGE` | `danielqsj/kafka-exporter:latest` | Consumer lag exporter image |
| `PROMETHEUS_RETENTION` | `15d` | Prometheus TSDB retention |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | Change before any external exposure |

## File Structure

```
kafka-metrics/
├── docker-compose.yml            # Full stack definition
├── .env                          # All tuneable variables
├── Makefile                      # Convenience targets
│
├── jmx-exporter/
│   ├── kafka-broker.yml          # JMX → Prometheus metric mapping rules
│   └── jmx_prometheus_javaagent-1.5.0.jar  # Downloaded by 'make download-jmx-exporter'
│
└── monitoring/
    ├── prometheus.yml            # Prometheus scrape config (JMX + kafka-exporter + self)
    ├── alerts/
    │   └── kafka.yml             # Alert rules: broker health + consumer lag
    └── grafana/
        └── provisioning/
            ├── datasources/
            │   └── prometheus.yml  # Auto-provisions Prometheus datasource
            └── dashboards/
                └── dashboard.yml   # Points Grafana at /var/lib/grafana/dashboards
```

## Stopping & Cleanup

```bash
make down          # Stop containers (data preserved)
make clean         # Stop + delete all volumes + JAR
```

## Connecting from your application

```
bootstrap.servers=localhost:9092,localhost:9094,localhost:9096
```

Producer settings for durability matching the cluster config:

```properties
acks=all
retries=3
enable.idempotence=true
```

## Production Hardening Checklist

Before using this setup beyond local development:

- [ ] **TLS encryption** — add `SSL://` listeners with keystores/truststores
- [ ] **SASL authentication** — SCRAM-SHA-512 or mTLS per client
- [ ] **ACLs** — restrict which clients can read/write which topics
- [ ] **Separate controller nodes** — dedicate 3 nodes as controllers only
- [ ] **Rack awareness** — set `broker.rack` per host for cross-zone replication
- [ ] **Disk monitoring** — alert at 70% disk; Kafka stops accepting writes at 100%
- [ ] **Grafana auth** — replace `admin/admin` with SSO or strong credentials
- [ ] **Prometheus storage** — use persistent remote storage (Thanos/Cortex) for long-term retention
- [ ] **JMX exporter security** — restrict port 7071 with network policies in production
