# Universal OTel dashboard specification

Dashboard: `elements-universal-otel.json`

This document defines the intended behavior of the dashboard.

## Conventions

- **Error logs** = logs with severity Error, Fatal or Critical.
- Name HTTP panels **incoming HTTP requests** for server spans and **outgoing HTTP requests** for client spans. Attribute outgoing requests to the calling service. Do not combine incoming and outgoing counts: a single request can produce both spans.
- **Spans** panels query Tempo span-metrics (`traces_spanmetrics_*`) in Prometheus, not TraceQL: cost depends on series count, not span volume. P99 comes from the classic histogram buckets, so it is interpolated within a bucket. Drill down to traces in Tempo.
- Identify HTTP spans by a recorded HTTP response status or `http.request.method`. Older `http.method` attributes are not supported. Do not count other client protocols as HTTP failures.
- **Kafka consumer processing** includes Kafka consumer spans for the processing operation. Kafka consumer spans without a messaging operation attribute are treated as processing. Producer spans are excluded.
- **Failed spans** are defined by OTel span status `error`. This is distinct from HTTP response status. The outgoing HTTP failure panel uses its own rule, which also covers error spans with no recorded response status.
- **4xx / 5xx** = HTTP response status 400-499 / 500-599, not OTel span status.
- HTTP status filtering and grouping use `http.response.status_code` only; older `http.status_code` attributes are not supported.
- **Metrics** = Prometheus metrics.
- Kafka metric panels distinguish missing group or topic configuration from an empty result for a configured selection.
- Kafka message trends use rolling 5-minute windows. Legends show the peak window value, not a sum of overlapping windows.
- HTTP operation rankings and the Kafka failure ranking aggregate by operation name across selected services. The Kafka P99 ranking groups by service and operation name together.
- Span counts reflect stored spans, not sampling-adjusted request totals.

## Filters

Helm populates Team, Apps, Consumer groups, and Produce topics from `elements-dashboards-data.json`. Import the rendered JSON to get those lists.

| Filter | Scope |
|---|---|
| Time range | Applies to all panels. |
| Environment | Selects the Tempo (trace links), Loki and Prometheus data sources. |
| Team | Determines the available apps, consumer groups and produce topics. |
| Apps | Filters service-based panels. Log panels require a non-empty `service_name`, including when Apps is set to **All**. |
| Consumer groups | Filters Kafka lag, consumed messages and the derived DLQ topics. |
| Produce topics | Filters the produced-message trend. |
| Namespace | Multi-select Kubernetes namespaces from the selected environment's Prometheus. Filters logs by `service_namespace` in Loki, span-metrics by `service_namespace`, and infrastructure metrics by Kubernetes namespace. Kafka broker metrics are unaffected. **All** (default) includes entries without namespace metadata. |

## Tabs

The dashboard has four tabs in the order below. Exceptions & errors opens by default.

### Exceptions & errors

Start here to spot errors and identify which service to investigate. Put the incoming HTTP 5xx count and percentage side by side in the top row. Keep HTTP 4xx secondary and place the raw error logs below the trends for drill-down.

| Panel | Source | Specification |
|---|---|---|
| Incoming HTTP requests with 5xx (count) | Spans | Line chart of 5xx counts per service per time bucket. |
| Incoming HTTP requests with 5xx (%) | Spans | Line chart of 5xx counts divided by incoming HTTP requests with a recorded response status, expressed as a percentage. Use the same services, filters and buckets as the count panel. Show only buckets with 5xx responses. |
| Error log volume | Logs | Line chart of error-log counts per service per time bucket. |
| Incoming HTTP requests with 4xx | Spans | Line chart of 4xx counts per service per time bucket. Treat spikes as a triage signal, not necessarily a server failure. |
| Consumer group lag | Metrics | Line chart of Kafka lag by consumer group and topic. Clamp negative lag to zero. Sustained or growing lag signals a backlog. |
| Produced messages on DLQ topics | Metrics | Line chart of new messages by DLQ topic, summed across partitions. Topics follow `<consumer-group>_dlq`; show positive values only. Distinguish no consumer groups configured from no DLQ activity. |
| Failed spans by service | Spans | Horizontal bars of absolute failed-span counts over the selected time range, highest first. Include server and Kafka consumer-processing spans, not client or producer spans. |
| Error logs | Logs | Latest 1,000 error logs, newest first. Show timestamp, service, message and trace ID, with links to logs and traces when available. |

### HTTP

Inspect incoming HTTP traffic, 5xx responses and request duration. Show outgoing HTTP failures separately. Use the incoming 5xx ranking here rather than duplicating the 5xx trend on Exceptions & errors.

| Panel | Source | Specification |
|---|---|---|
| Incoming HTTP requests by operation: top 15 by volume | Spans | Horizontal stacked bars by operation name. Rank by the count of requests with any recorded HTTP response status over the selected time range, highest first. Display only 2xx, 4xx and 5xx. |
| Incoming HTTP requests by service | Spans | Pie chart of request counts by service over the selected time range. |
| Incoming HTTP requests by operation: top 15 by 5xx count | Spans | Horizontal bars of 5xx counts by operation name over the selected time range, highest first. |
| Incoming HTTP requests over time | Spans | Line chart of request counts per service per time bucket. |
| Failed outgoing HTTP requests by calling service | Spans | Count HTTP client spans with a 4xx or 5xx response, or with span status `error` and an HTTP request method but no recorded response status. |
| Incoming HTTP request duration (P99) by service | Spans | Trend of the 99th-percentile server-span duration by service. |
| Incoming HTTP request duration (P99) by operation: top 15 slowest | Spans | Rank operation names by 99th-percentile server-span duration over the selected time range, slowest first. |

### Kafka

Inspect message flow and consumer processing. Broker metrics and application spans measure different things and should not be treated as equal counts.

| Panel | Source | Specification |
|---|---|---|
| Kafka consumer processing spans by service | Spans | Pie chart of consumer-processing span counts by service over the selected time range. Exclude producer spans. |
| Produced messages trend | Metrics | Line chart of produced-message counts by configured topic, summed across partitions. |
| Consumed messages trend | Metrics | Line chart of net committed-offset changes by consumer group and topic. Committed offsets do not prove successful processing. |
| Top 15 failed Kafka consumer operations | Spans | Rank operation names by failed consumer-processing span count across selected services over the selected time range, highest first. |
| Top 15 slowest Kafka consumer operations (P99) | Spans | Rank service and operation pairs by P99 consumer-processing span duration over the selected time range, slowest first. Show the span count alongside each P99 so low-volume results are visible. |

### Infrastructure

Check workload readiness and resource use for the selected namespaces.

| Panel | Source | Specification |
|---|---|---|
| Pods: total vs ready | Metrics | Line chart comparing total and ready pod counts by application workload and namespace. |
| CPU usage | Metrics | Line chart of CPU usage in cores per pod and namespace, using a 5-minute rate for the `application` container. |
| Memory usage | Metrics | Line chart of memory working set in bytes per pod and namespace for the `application` container. |
| Pod restarts by workload | Metrics | Line chart of 5-minute increases in container restart counts by workload and namespace, not lifetime totals. Highlight restarted containers whose last recorded termination reason was `OOMKilled`; this is not an exact count of OOM kills. |
