# Kafka Metrics — Local Kafka Cluster + Grafana Observability Stack

A 3-broker Apache Kafka 4.x cluster running in **KRaft mode** (no ZooKeeper),
with full observability via **Grafana Alloy → Mimir → Grafana**.

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  Host machine                                                    │
│                                                                  │
│  localhost:9092 ──► kafka1 (broker+controller)                  │
│  localhost:9094 ──► kafka2 (broker+controller)                  │
│  localhost:9096 ──► kafka3 (broker+controller)                  │
│                                                                  │
│  localhost:8080 ──► Kafka UI   (topic / consumer management)    │
│  localhost:12345 ──► Alloy UI  (component graph + debug)        │
│  localhost:9009 ──► Mimir      (metrics storage + query API)    │
│  localhost:3000 ──► Grafana    (dashboards)                     │
└──────────────────────────────────────────────────────────────────┘
                   Internal network (kafka-net)
        kafka1:29092   kafka2:29092   kafka3:29092
            │               │               │
            └───────────────┴───────────────┘
               KRaft Raft quorum (:9093 each)
               JMX exporter     (:7071 each) ◄─┐
                                                │  Grafana Alloy
               prometheus.exporter.kafka    ◄───┤  (embedded)
                                                │
               prometheus.exporter.blackbox ◄───┘  TCP + TLS probes
                          │
                          ▼
                   Grafana Mimir :9009
                          │
                          ▼
                   Grafana :3000
```

## How metrics flow

```
Kafka JVM (per broker)
  └── jmx_prometheus_javaagent.jar  :7071
        └── broker metrics (throughput, latency, ISR, GC…)
              └── Alloy prometheus.scrape "kafka_jmx"  every 10s

Alloy prometheus.exporter.kafka "lag"  (embedded kafka_exporter)
  └── connects as Kafka client to all 3 brokers
        └── reads __consumer_offsets topic
              └── consumer group lag per partition  every 15s

Alloy prometheus.exporter.blackbox "kafka_cert"  (embedded blackbox_exporter)
  └── TCP probe each broker (kafka1:29092, kafka2:29092, kafka3:29092)
        └── port reachability + (optional) TLS cert expiry  every 60s

All three → prometheus.remote_write → Mimir → Grafana
```

**Three collection paths cover different layers:**

| Source | What it sees | Alloy component | job label |
|---|---|---|---|
| JMX agent (inside each broker JVM) | Broker internals: request rates, ISR, log sizes, GC, JVM heap | `prometheus.scrape "kafka_jmx"` | `kafka-jmx` |
| Embedded kafka_exporter | Consumer group lag, committed offsets, topic partition offsets | `prometheus.exporter.kafka "lag"` | `kafka-consumer-lag` |
| Embedded blackbox_exporter | TCP port reachability; TLS certificate expiry (when TLS enabled) | `prometheus.exporter.blackbox "kafka_cert"` | `kafka-blackbox` |

## Prerequisites

- Docker Engine 24+ and Docker Compose v2
- `curl` (for JAR download via `make`)
- ~5 GB free RAM (3 × 1 GB brokers + Alloy + Mimir + Grafana)

## Quick Start

```bash
# 1. Download the JMX exporter JAR (once; stored in jmx-exporter/, not committed to git)
make download-jmx-exporter

# 2. Start everything
docker compose up -d

# 3. Check health (~30s for brokers to become healthy, ~60s for Mimir ingester)
docker compose ps

# 4. Open the UIs
open http://localhost:8080    # Kafka UI
open http://localhost:12345   # Alloy UI (component graph + live debug)
open http://localhost:9009    # Mimir (raw API)
open http://localhost:3000    # Grafana (admin / admin)
```

## Grafana Dashboards

Grafana is pre-wired to Mimir as its default datasource. Import community dashboards:

| Dashboard ID | Name | Notes |
|---|---|---|
| **7589** | Kafka Exporter Overview | Consumer lag + broker metrics |
| **721** | Kafka Overview | Alternative layout |

Steps: Grafana → Dashboards → Import → enter ID → select **Mimir** datasource → Import.

> **Note:** Dashboard 7589 uses `kafka_consumergroup_lag`. With Alloy's embedded
> exporter the metric is named `kafka_consumergroup_uncommitted_offsets`. Update
> the panel queries if panels show no data (find/replace in the JSON model).

## Verifying Metrics

### Check Alloy component health

```bash
# All components should show "healthy" — open the graph UI
open http://localhost:12345
```

Or via API:

```bash
curl -s http://localhost:12345/api/v0/web/components | \
  python3 -c "
import sys, json
for c in json.load(sys.stdin):
    print(c['name'], '->', c['health']['state'])
"
```

### Query Mimir directly

```bash
# Broker metrics — active controller (should be 1)
curl -sG 'http://localhost:9009/prometheus/api/v1/query' \
  --data-urlencode 'query=kafka_controller_kafkacontroller_activecontrollercount_value'

# Consumer lag — total per group+topic
curl -sG 'http://localhost:9009/prometheus/api/v1/query' \
  --data-urlencode 'query=sum(kafka_consumergroup_uncommitted_offsets) by (consumergroup, topic)'

# Blackbox probe success (1 = port open, 0 = unreachable)
curl -sG 'http://localhost:9009/prometheus/api/v1/query' \
  --data-urlencode 'query=probe_success{job="kafka-blackbox"}'

# List all metric names from the blackbox exporter
curl -sG 'http://localhost:9009/prometheus/api/v1/label/__name__/values' \
  --data-urlencode 'match[]={job="kafka-blackbox"}'
```

### Key metrics reference

**Broker metrics** — job=`kafka-jmx`, sourced from JMX agent:

| PromQL | What it shows |
|---|---|
| `kafka_server_replicamanager_underreplicatedpartitions_value` | Under-replicated partitions (should be 0) |
| `kafka_controller_kafkacontroller_activecontrollercount_value` | Active controller count (should be 1) |
| `kafka_controller_kafkacontroller_offlinepartitionscount_value` | Offline partitions (should be 0) |
| `kafka_network_requestmetrics_totaltimems_99thpercentile{request="Produce"}` | 99th pct produce latency |
| `rate(kafka_server_brokertopicmetrics_messagesinpersec_count[5m])` | Messages/sec |
| `kafka_server_brokertopicmetrics_bytesinpersec_count` | Bytes in/sec |

**Consumer lag metrics** — job=`kafka-consumer-lag`, sourced from embedded kafka_exporter:

> ⚠️ Alloy's embedded exporter uses **`kafka_consumergroup_uncommitted_offsets`**
> (not `kafka_consumergroup_lag` as the standalone container did).

| PromQL | What it shows |
|---|---|
| `kafka_consumergroup_uncommitted_offsets` | Lag per group / topic / partition |
| `sum(kafka_consumergroup_uncommitted_offsets) by (consumergroup, topic)` | Total lag per group+topic |
| `kafka_consumergroup_uncommitted_offsets_sum` | Pre-aggregated total lag |
| `kafka_consumergroup_current_offset` | Last committed offset per partition |
| `kafka_topic_partition_current_offset` | Latest broker-side offset per partition |
| `kafka_topic_partitions` | Partition count per topic |

> **Consumer lag metrics only appear once a named consumer group has committed
> at least one offset.** Anonymous consumers (no `--group` flag) do not appear.

**Blackbox probe metrics** — job=`kafka-blackbox`, sourced from embedded blackbox_exporter:

| PromQL | What it shows |
|---|---|
| `probe_success{job="kafka-blackbox"}` | `1` = TCP port open, `0` = unreachable |
| `probe_duration_seconds{job="kafka-blackbox"}` | TCP connect latency per broker |
| `probe_ssl_earliest_cert_expiry{job="kafka-blackbox"}` | Unix timestamp of the nearest expiring cert _(TLS only)_ |
| `probe_ssl_last_chain_expiry{job="kafka-blackbox"}` | Expiry of the last cert in the chain _(TLS only)_ |
| `probe_tls_version_info{job="kafka-blackbox"}` | Negotiated TLS version _(TLS only)_ |

**Certificate expiry alert expression** (days until expiry, once TLS is enabled):

```promql
(probe_ssl_earliest_cert_expiry{job="kafka-blackbox"} - time()) / 86400 < 30
```

> **TCP vs TLS probes:**
> - `tcp_connect` module — used today (PLAINTEXT listeners). Checks port reachability only.
> - `tcp_tls` module — activates TLS cert checks. The targets are defined but **commented out**
>   in `alloy/config.alloy`. Uncomment and point them at your SSL listener ports once TLS
>   is enabled on the brokers.

## Kafka Operations

> **Important:** All Kafka CLI tools must be run with `env KAFKA_OPTS=''` inside
> a broker container. `KAFKA_OPTS` loads the JMX agent — without unsetting it,
> the CLI tool tries to bind port 7071 (already in use) and crashes immediately.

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
# Use INTERNAL listener (kafka1:29092) when exec-ing into a container.
# localhost:9092 triggers warnings — the EXTERNAL address is unreachable from inside Docker.
docker exec -it kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --topic my-topic

docker exec -it kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --topic my-topic --group my-consumer-group --from-beginning
```

Or connect directly from the host using `kcat`:

```bash
# brew install kcat
echo "hello" | kcat -P -b localhost:9092,localhost:9094,localhost:9096 -t my-topic
kcat -C -b localhost:9092,localhost:9094,localhost:9096 -t my-topic -o beginning
```

### Check consumer group lag

```bash
docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --describe --group my-consumer-group
```

### Check KRaft quorum

```bash
docker exec kafka1 env KAFKA_OPTS='' /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka1:29092 describe --status
```

## Bootstrap addresses

| Context | Address |
|---|---|
| Inside container (`docker exec`) | `kafka1:29092,kafka2:29092,kafka3:29092` (INTERNAL) |
| From host machine / your app | `localhost:9092,localhost:9094,localhost:9096` (EXTERNAL) |

Producer settings for full durability:

```properties
bootstrap.servers=localhost:9092,localhost:9094,localhost:9096
acks=all
retries=3
enable.idempotence=true
```

## Configuration

All tuneable values live in `.env`:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_CLUSTER_ID` | (generated) | Must be identical on all brokers — never change after first start |
| `KAFKA_IMAGE` | `apache/kafka:4.2.0` | Kafka image tag |
| `KAFKA_HEAP_OPTS` | `-Xms1G -Xmx1G` | JVM heap per broker |
| `KAFKA_LOG_RETENTION_HOURS` | `168` (7 days) | Message retention |
| `KAFKA_NUM_PARTITIONS` | `6` | Default partitions for new topics |
| `JMX_EXPORTER_VERSION` | `1.5.0` | JMX exporter JAR version |
| `ALLOY_IMAGE` | `grafana/alloy:latest` | Grafana Alloy image |
| `MIMIR_IMAGE` | `grafana/mimir:latest` | Grafana Mimir image |
| `GRAFANA_IMAGE` | `grafana/grafana:latest` | Grafana image |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | **Change before any external exposure** |

## File Structure

```
kafka-metrics/
├── docker-compose.yml              # Full stack definition
├── .env                            # All tuneable variables
├── Makefile                        # Convenience targets
│
├── jmx-exporter/
│   ├── kafka-broker.yml            # JMX → Prometheus metric mapping rules
│   └── jmx_prometheus_javaagent-1.5.0.jar   # Downloaded by 'make download-jmx-exporter'
│
├── alloy/
│   └── config.alloy                # Alloy pipeline: JMX + kafka_exporter + blackbox → Mimir
│
├── mimir/
│   └── mimir.yml                   # Mimir monolithic config (filesystem storage)
│
└── monitoring/
    ├── alerts/
    │   └── kafka.yml               # Alert rules: broker health + consumer lag
    └── grafana/
        └── provisioning/
            ├── datasources/
            │   └── prometheus.yml  # Auto-provisions Mimir as default datasource
            └── dashboards/
                └── dashboard.yml   # Dashboard provider config
```

## Stopping & Cleanup

```bash
make down    # Stop containers (data preserved in Docker volumes)
make clean   # Stop + delete all volumes + JMX exporter JAR
```

## Production Hardening Checklist

Before using this setup beyond local development:

- [ ] **TLS encryption** — add `SSL://` listeners with keystores/truststores; then uncomment the `tcp_tls` blackbox targets in `alloy/config.alloy` to enable cert expiry monitoring
- [ ] **SASL authentication** — SCRAM-SHA-512 or mTLS per client
- [ ] **ACLs** — restrict which clients can read/write which topics
- [ ] **Separate controller nodes** — dedicate 3 nodes as controllers, scale brokers independently
- [ ] **Rack awareness** — set `broker.rack` per host for cross-zone replication
- [ ] **Disk monitoring** — alert at 70% disk; Kafka stops accepting writes at 100%
- [ ] **Grafana auth** — replace `admin/admin` with SSO or strong credentials
- [ ] **Mimir object storage** — switch from `filesystem` to S3/GCS for production durability
- [ ] **Mimir multi-tenancy** — enable `multitenancy_enabled: true` and send `X-Scope-OrgID` headers
- [ ] **Alloy TLS** — secure the Alloy UI (`:12345`) and remote_write endpoint
- [ ] **JMX port isolation** — port 7071 is internal only; enforce with network policies in production
