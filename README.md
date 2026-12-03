# Telemetry POC

A local observability demo that follows an order across four .NET 10 services, Kafka (Redpanda), and HTTP. The OpenTelemetry Collector sends traces to Tempo, logs to Loki, and metrics to Mimir. Grafana lets you explore all three; Azurite emulates Azure Blob Storage for the telemetry backends.

## Run locally

Start Podman (including its VM on Windows or macOS) and make sure a Compose provider is installed. From the repository root:

```powershell
podman compose up -d --build
```

Once `http://localhost:8081/health` responds, submit an order through Envoy. The request returns HTTP `202 Accepted` with an order ID; downstream processing is asynchronous.

```powershell
Invoke-RestMethod -Method Post -Uri 'http://localhost:8081/orders' `
  -Headers @{ 'tenant-id' = 'tenant-a' } -ContentType 'application/json' `
  -Body '{"product":"Widget","quantity":3}'
```

In [Grafana](http://localhost:3000), open **Explore** and select **Tempo** to look for traces from `ServiceA`. Use **Loki** for logs and **Mimir** for metrics.
Inspect Kafka topics in [Redpanda Console](http://localhost:8085) or [AKHQ](http://localhost:11111).
To stop the stack without removing its data volumes, run `podman compose down`.

## Order flow

| Component | Role |
| --- | --- |
| Envoy | Receives traffic on port `8081`, forwards it to ServiceA, and emits spans and JSON access logs (`podman logs envoy`). Port `8091` bypasses Envoy for debugging. |
| ServiceA | Writes the order and its outbox record to SQL Server in one transaction. A background worker publishes `orders.created` to Kafka. |
| ServiceB | Consumes `orders.created`, increments a Redis counter, and publishes `orders.processed`. |
| ServiceC | Consumes `orders.processed`, calls ServiceD with retries, and indexes successful orders in Elasticsearch. |
| ServiceD | Handles `POST /notifications`, periodically returns HTTP 500 to exercise retries, and otherwise runs `SELECT GETDATE()` against SQL Server. |

`Shared.Messaging` provides Kafka contracts, workers, and W3C trace context propagation. `Shared.Outbox` implements the transactional outbox, and `Shared.Telemetry` configures instrumentation and OTLP export.

## Tenant propagation

- Send `tenant-id` on HTTP requests other than `/health`. The services forward it explicitly over HTTP and Kafka and record it as `tenant.id` on selected spans and in HTTP log scopes. They do not use OpenTelemetry baggage.
- ServiceC deliberately allows tenant IDs to mix under concurrent processing. Submit orders for different tenants concurrently and look for more than one `tenant.id` in a single trace.

## Backend configuration

Set `Team` per service in [Compose](docker-compose.yml) to change the `team` resource attribute emitted on traces, logs, and metrics. The application tenant (`tenant.id`) is not a resource attribute or a metric label; it is recorded on spans and in HTTP log scopes.

- **Tempo:** [Tempo](observability/tempo-1.yaml) receives all spans with `payload` removed. [Tempo 2](observability/tempo-2.yaml) receives only spans with `payload`, unredacted.
  Both use `storage.trace.block.parquet_dedicated_columns` to speed up attribute queries. The `team` resource column matches `{ resource.team = "team-a" }`.
  The existing `tenant.id` column has resource scope, so it does not help with `{ span.tenant.id = "tenant-a" }`; set its scope to `span` in both configs to optimize that query.
- **Loki:** [Loki's config](observability/loki-config.yaml) controls OTLP index labels via `distributor.otlp_config.default_resource_attributes_as_index_labels`.
  `team` is indexed, but listing `tenant.id` there does not index a log-scope field. Filter that structured metadata with `{team="team-a"} | tenant_id="tenant-a"`.
  Keep high-cardinality tenant IDs out of the stream index.
- **Mimir:** [Mimir's config](observability/mimir.yaml) sets the exemplar limit; it does not promote resource attributes to metric labels.
  Query `target_info{team="team-a"}` and join on `job` and `instance`, or enable [resource attribute promotion](https://grafana.com/docs/mimir/latest/configure/configure-otel-collector/#work-with-default-opentelemetry-labels) for `team` to filter metrics directly.
  Per-tenant metrics would require recording the tenant as a metric attribute; each value can create additional time series.

Backend tenant routing is separate from filtering by `tenant.id`.
The [Collector](observability/otel-collector-config.yaml) sets `X-Scope-OrgID` from incoming **OTLP metadata** named `tenant-id`, falling back to `default`.
The app exporters do not send that metadata, and the [Grafana data sources](observability/grafana/provisioning/datasources/datasources.yaml) query `default`.
Sending a `tenant-id` on an order request does not change the telemetry backend tenant.

This stack is for local development only. Use synthetic data: request payload capture can include headers, query strings, and bodies.
