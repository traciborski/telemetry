# Tempo architecture (POC)

This spec must stay in sync with [`docker-compose.yml`](../docker-compose.yml) and [`observability/tempo.yaml`](../observability/tempo.yaml). Update it whenever either file changes.
The baseline is TEST (`tempo-dev`), rendered 1:1 into [`observability/tempo-baseline/`](../observability/tempo-baseline/).

## Data flow

```
services / k6 ──OTLP──► otel-collector ──OTLP gRPC──► tempo-distributor
                                                           │ produce
                                                           ▼
                                              Redpanda topic tempo-traces (3 partitions)
                         ┌──────────────────────────┼──────────────────────────┐
                         ▼                          ▼                          ▼
              live-store-0..2              block-builder-0..2            metrics-generator
              (recent data, queryable)     (writes vParquet5 blocks)     (span-metrics, service-graphs)
                         │                          │                          │ remote_write
                         │                          ▼                          ▼
                         │                  Azurite blob: tempo-traces       Mimir
                         │                          ▲
                         │          backend-scheduler ─► backend-worker (compaction, retention)
                         ▼                          │
   Grafana / bench ──► query-frontend :3200 ──► querier-0..1 ──► memcached (footer, bloom, page, frontend-search)
```

- **Write path:** distributor → Kafka. No ingesters and no replication factor.
- **Read path:** query-frontend shards jobs. Data younger than `query_backend_after` (15m) comes from the live-store; older data comes from blocks in object storage.
- **Ring:** memberlist, `join_members: dns+tempo-gossip-ring:7946` (a network alias shared by every Tempo container).
- **Partition ownership:** block-builder (`partitions_per_instance: 1`) and live-store derive their partition from the hostname ordinal `-N`. Their replica count must equal the number of partitions.

## Components

| Component | Container(s) | Local | TEST | Notes |
|---|---|---:|---:|---|
| distributor | `tempo-distributor` | 1 | 3 | OTLP 4317/4318 |
| live-store | `tempo-live-store-0..2` | 3 | 3 | = partitions |
| block-builder | `tempo-block-builder-0..2` | 3 | 3 | = partitions |
| query-frontend | `tempo-query-frontend` | 1 | 2 | only port published to the host: **3200** |
| querier | `tempo-querier-0..1` | 2 | 6 (4 CPU / 8 Gi) | main local constraint |
| backend-scheduler | `tempo-backend-scheduler` | 1 | 1 | |
| backend-worker | `tempo-backend-worker-0` | 1 | 3 | |
| metrics-generator | `tempo-metrics-generator` | 1 | 1 | → `mimir:9009` |
| gateway | – | 0 | 3 | not needed locally |
| memcached parquet-footer | `tempo-memcached-parquet-footer` | 128 MB | 1 GB | |
| memcached bloom | `tempo-memcached-bloom` | 256 MB | 2 GB | |
| memcached frontend-search | `tempo-memcached-frontend-search` | 128 MB | 1 GB | |
| memcached parquet-page | `tempo-memcached-parquet-page` | 512 MB | 2 × 4 GB | |
| memcached shared | – | 0 | 3 | not referenced by the TEST Tempo config |
| `redpanda-init` | one-shot | – | – | creates or extends `tempo-traces` to 3 partitions |

Image: `grafana/tempo:3.1.1` (same as TEST) and `memcached:1.6.45-alpine` (`-I 5m -c 4096`, as on TEST).

## Key parameters (identical to TEST)

| Area | Value |
|---|---|
| Multitenancy | on; local tenant `default` (`X-Scope-OrgID`) |
| Block | vParquet5; dedicated columns: resource `service.namespace`; span `http.request.method`, `http.response.status_code` (int), `messaging.system`, `messaging.operation`, `messaging.operation.type` |
| Query-frontend metrics | `target_bytes_per_job 200MB`, `interval 30m`, `query_backend_after 15m`, `concurrent_jobs 1000`, `max_duration 0` |
| Query-frontend search | `target_bytes_per_job 100MB`, `concurrent_jobs 1000` |
| Querier | `max_concurrent_queries 20`, `search.query_timeout 60s` |
| Storage | `blocklist_poll 5m`, `pool.max_workers 400`, retention 720h |
| Compaction | `compaction_window 1h`, `max_block_bytes 100GB`, input blocks 2–4 |
| Metrics-generator | span-metrics + service-graphs, native histograms `both`, dimensions = the dedicated columns |
| Misc | `stream_over_http_enabled: false` |

## Local differences (each marked `# POC:` in `tempo.yaml`)

- Kafka `redpanda:9092` without SASL; topic `tempo-traces`. The topic is created by `redpanda-init`, because Redpanda ignores `auto_create_topic_default_partitions`.
- Azure Blob → Azurite (`devstoreaccount1`, `endpoint_suffix: azurite:10000`, container `tempo-traces`).
- memcached: `addresses: dns+tempo-memcached-<role>:11211` instead of k8s SRV discovery. The "experimental DNS-based discovery" warning is expected.
- Hostnames: `tempo-backend-scheduler`, `tempo-query-frontend`; `cluster_label: tempo-poc`; `usage_report` off.
- `live_store.readiness_max_wait: 30s` (default 30m on an empty topic).
- Fewer replicas and smaller caches (table above).
- `overrides.defaults.ingestion` lifted (rate/burst 1 GB/s, `max_traces_per_user` 1e7); TEST: 30 MB/s, 10k traces.
- Collector `otlp/tempo`: `sending_queue` 100 consumers / 200 batches (default 10 consumers caps at ~28k spans/s).
- Metrics-generator (cost, BENCHMARKS #13): `generate_native_histograms: native` (TEST: `both`) and processors `span-metrics-latency` + `span-metrics-count` + `service-graphs` (TEST: `span-metrics`, which also emits the unused `traces_spanmetrics_size_total`). ~6.8k → ~0.8k active series.

## Health

| Check | Expected |
|---|---|
| `tempo_live_store_ready` | 1 on every live-store |
| `tempo_block_builder_owned_partitions` | 1 per block-builder (partitions 0/1/2) |
| `tempo_ingest_group_partition_lag_seconds` | a few seconds |
| `tempo_distributor_kafka_write_bytes_total` | increasing under load |
| `curl http://127.0.0.1:3200/ready` | `ready` |

Use `127.0.0.1` rather than `localhost` from Windows: `localhost` tries `::1` first and adds about 2 s per request.

## Re-render the baseline

```powershell
$r = "$env:TEMP\tempo-render"; New-Item -ItemType Directory -Force $r | Out-Null
git -C ..\PT.HelmCharts archive -o "$r\chart.tar" 2c0ed2e first-party/tempo-distributed third-party/tempo-distributed/4.4.1
tar -xf "$r\chart.tar" -C $r
# The chart depends on file://../../third-party, so mount the whole tree.
podman run --rm --entrypoint sh -v "${r}:/r" -w /r/first-party/tempo-distributed docker.io/alpine/helm:3.16.4 `
  -c "helm dependency build >/dev/null; helm template tempo-dev . -f values.yaml -f values.tech-dev-elements.yaml"
```

Copy the `tempo.yaml` and `overrides.yaml` ConfigMaps into `observability/tempo-baseline/`, then diff them against `observability/tempo.yaml`.
