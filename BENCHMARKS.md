# Benchmarks – Tempo TraceQL metrics (dashboard `elements-universal-otel`)

Method and matrix: see [PLAN.md](PLAN.md), Etap 6. Architecture: [docs/tempo-architecture.md](docs/tempo-architecture.md).
Results are **relative** (before/after on the same machine). Raw output lands in `bench-results/` (git-ignored); copy the summary table here.

## Environment

| | |
|---|---|
| Host | Windows, Podman VM 16 CPU / 15 GB RAM |
| Tempo | 3.1.1, config = TEST baseline (`observability/tempo.yaml`), replicas per [spec](docs/tempo-architecture.md#components) |
| Object storage | Azurite |
| Grafana | 13.1.3 |
| Max ingest | ~43k spans/s via collector (`load.ps1 -Rate 20000`); VM RAM ~14.5/15.7 GB at peak |

## Tools

```powershell
podman compose down -v; podman compose up -d                 # clean volumes
./scripts/load.ps1 -Rate 20000 -Duration 2m                  # k6 xk6-client-tracing → collector, ~3.6 spans/trace
# wait ~15 min (query_backend_after 15m + blocklist_poll 5m) so the window is served from backend blocks only
./scripts/bench.ps1 -Range 15m,1h,6h -End '<load end, rounded up>' -Mode Burst -Cold -Repeat 3 -Label baseline
./scripts/bench.ps1 -Range 1h -End '<same>' -Mode Single -Cold -Repeat 3 -Label baseline-single
./scripts/bench.ps1 -Dashboard bench-results/<variant>.json ...  # query-shape experiments on a modified copy of the dashboard
./scripts/bench.ps1 -Range 15m,1h -Mode Burst -Repeat 3 -Label promql   # current dashboard: span-metrics PromQL against Mimir (no -End/-Cold: Mimir has no result cache, data must be recent)
```

- `bench.ps1` runs every Tempo (TraceQL) and span-metrics (Prometheus) query of the dashboard. `Burst`: all 15 queries in parallel, which simulates opening the dashboard. `Single`: queries run one by one, giving each query's own cost.
- `-Cold`: `flush_all` on every memcached before each run (Burst) or each query (Single). Cold is the headline number.
- `-End`: fixed window end, so every run reads the same data. Without it the window slides and data moves between live-stores and backend mid-run.
- Variables default to Apps=All, Namespace=All; `step` is computed the same way as in Grafana (`maxDataPoints` 30).
- Only the Tempo stack, collector, Grafana, Loki and Mimir run; POC services, SQL Server, Elasticsearch, Redis, AKHQ and envoy are stopped (RAM).

## Reference dataset

| Name | Rate [traces/s] | Duration | Spans | Notes |
|---|---:|---:|---:|---|
| ds-6m | 20000 (k6 achieved ~13.9k) | 2m (13:47:32–13:49:50) | 6,024,455 in backend (6,083,894 sent, 0 discarded) | clean volumes; ~44k spans/s; window `End=2026-12-17T14:00` |

Known limitation: the generator cannot mark consumer spans as errors, so the "failed Kafka consumer" panels return 0.

Memory limits of this machine (VM 15.7 GB): live-stores keep the last ~15 min in RAM (~1 KB/span), and block-builders build
a whole 5 min cycle in RAM (~3 GB each for ~2M spans per partition). 11.5M spans in one burst exhausted the VM (podman DNS/port
forwarding broke). For more data load slower and longer — backend data lives on disk, RAM depends on rate, not total.

Block-builders log `consumeCycle failed: no partitions assigned` right after start (partition ring not yet populated by
live-stores) and retry after `consume_cycle_duration` (5m) — expected, no action.

## Baseline

Dataset `ds-6m`, `End=2026-12-17T14:00`, cold, Apps=All, Namespace=All. Raw: `bench-results/20261217-14*-baseline*.{md,json}`.

**Dashboard open (Burst, 15 queries in parallel), wall time:**

| Range | p50 [ms] | max [ms] | Errors |
|---|---:|---:|---:|
| 15m | 7657 | 7835 | 0 |
| 1h | 7080 | 7144 | 0 |
| 6h | 7643 | 8973 | 0 |

**Per query (Single, 1h), cold:**

| Panel | p50 [ms] | MB inspected | jobs |
|---|---:|---:|---:|
| Failed outgoing HTTP requests by calling service | 1000 | 90.7 | 8 |
| Failed spans by service | 834 | 59.8 | 8 |
| Incoming HTTP request duration (P99) by operation: top 15 slowest | 1237 | 103.5 | 8 |
| Incoming HTTP request duration (P99) by service | 1163 | 90.8 | 8 |
| Incoming HTTP requests by operation: top 15 by 5xx count | 732 | 51.7 | 8 |
| Incoming HTTP requests by operation: top 15 by volume | 946 | 62 | 8 |
| Incoming HTTP requests by service | 1086 | 77.3 | 8 |
| Incoming HTTP requests over time | 1061 | 66 | 8 |
| Incoming HTTP requests with 4xx | 624 | 39.1 | 8 |
| Incoming HTTP requests with 5xx (%) | 1124 | 78.1 | 8 |
| Incoming HTTP requests with 5xx (count) | 791 | 39.1 | 8 |
| Kafka consumer processing spans by service | 799 | 56.6 | 8 |
| Top 15 failed Kafka consumer operations | 668 | 29.1 | 8 |
| Top 15 slowest Kafka consumer operations (P99) | 987 | 84.4 | 8 |
| Top 15 slowest Kafka consumer operations (P99) #2 | 874 | 59.5 | 8 |
| **Sum** | **13952** | | |

Observations:
- Each query alone takes 0.6–1.2 s, but the 15 in parallel take ~7 s: parallelism only gives ~2× over the sequential sum (14 s).
  The dashboard-open time is bound by read-path concurrency/CPU (2 queriers locally), not by any single query.
- Range barely matters (15m ≈ 1h ≈ 6h): the same blocks are read, the empty part of the window is cheap.
- Heaviest by bytes: P99 duration by operation (103.5 MB), failed outgoing HTTP (90.7 MB), P99 by service (90.8 MB).

## Experiments

One change per entry: change → result vs baseline → decision (keep / reject / take to TEST).

| # | Date | Change | Result vs baseline | Decision |
|---|---|---|---|---|
| 0 | 2026-12-17 | Control re-run (after compaction: 1 backend block instead of 4; 9 jobs/query) | Burst 1h p50 7008 ms, Single sum 11439 ms. Cold burst burns ~75 CPU-s on queriers (~7.4 of 16 cores) – CPU-bound, not queueing (`podman stats` average misled earlier) | new reference for experiments |
| 1 | 2026-12-17 | Query: drop namespace clause (what `Namespace=All` effectively means) | Burst 5768 ms (−18 %), Single 10073 ms (−12 %) | take to TEST: emit the clause only when Namespace ≠ All |
| 2 | 2026-12-17 | Query: #1 + drop Apps regex (`Apps=All`) | Burst 5237 ms (−25 %), Single 9013 ms (−21 %) | take to TEST: same – omit the filter at All |
| 3 | 2026-12-17 | Query: #1 + Apps `=~ ".*"` instead of 11-name alternation | Burst 5850 ms, Single 9689 ms – same as #1: Tempo does **not** short-circuit `.*` | reject: only removing the clause helps |
| 4 | 2026-12-17 | Query: #1 + drop legacy fallbacks (`span.http.method`, `span.messaging.operation`) | Burst 4850 ms (−31 %), Single 7695 ms (−33 %); MB read −20…−45 % per panel | take to TEST once all services emit current semconv (Stage 2) |
| 5 | 2026-12-17 | Query: #1 + #2 + #4 | Burst 4579 ms (−35 %), Single 7590 ms (−34 %) | target shape of the queries |
| 6 | 2026-12-17 | Read path: `query_frontend.metrics.target_bytes_per_job` 200 MB → 50 MB | Still 9 jobs/query (split is by block/interval here, blocks < 50 MB per job); Burst 7255 ms, Single 11872 ms – no change | reject (reverted) |
| 7 | 2026-12-17 | Read path: `querier.max_concurrent_queries` 20 → 50 | Burst 8339 / 7436 ms (two runs) – slightly worse | reject (reverted) |
| 8 | 2026-12-17 | Cache: warm burst, same and shifted windows (14:00 / 14:01 / 14:05 / 14:30) | ~230 ms for all – job results of blocks fully inside the window come from the frontend cache, even when the window moves | keep (already on) |
| 9 | 2026-12-17 | Cache: window edge cuts through the block (End 13:49, 13:49:30; data 13:47–13:50) | 3.2–3.8 s every time, also on exact repeat – jobs that only partially cover a block are **not** cached | explains refresh cost: recent data (live-stores) + edge blocks are always recomputed |
| 10 | 2026-12-17 | Alternative: same 15 panels as PromQL on span-metrics in Mimir (all as range queries, 30 points over 1h) | Burst 184–269 ms (each query 10–140 ms) vs 4.6–7 s TraceQL. Cost depends on series count (~6.8k active series), not on span volume – does not grow with traffic | take to TEST for the overview panels; keep TraceQL for drill-down / exemplars |
| 11 | 2026-12-17 | Query: #1 + Apps clause replaced by `true &&` (what a variable could render at All) | Burst 4445 ms (−37 %) – same as dropping the clause (#2) | take to TEST: Apps/Namespace filter variables that render `true` at All |
| 12 | 2026-12-17 | Dashboard: all 13 Tempo panels converted to span-metrics PromQL (`traces_spanmetrics_calls_total` / `_latency`, `increase`/`rate`, instant queries for bars/pies/tables) | Burst 15m p50 183 ms, 1h p50 196 ms (15 queries, 10–120 ms each, 0 errors); all panels render in Grafana | **keep** – dashboard is now independent of span volume |
| 13 | 2026-12-17 | Cost: metrics-generator `generate_native_histograms` both → **native**, processors `span-metrics` → `span-metrics-latency` + `span-metrics-count` (drops unused `traces_spanmetrics_size_total`); P99 panels use native `traces_spanmetrics_latency` | Active `traces_*` series 6762 → **798 (−88 %)**: 3666 span-metrics + 1188 service-graph bucket series and 282 size series gone. Dashboard burst unchanged (15m 196 ms, 1h 185 ms). P99 more accurate: HTTP (true max 0.8 s) native 0.82 s vs classic 1.006 s vs TraceQL 1.05 s; Kafka (uniform 1–2000 ms, true P99 1.98 s) native 1.98 s vs classic 2.03 s | **take to TEST** – check that TEST Mimir/Prometheus accepts native histograms (`native_histograms_ingestion_enabled`; works with the local Mimir); Grafana service-graph view supports native |
| 14 | 2026-12-17 | Parquet / drill-down check (no config change): TraceQL search + trace by ID over `ds-6m` backend blocks, memcached flushed; then the same with `tempo-querier-1` stopped | Search warm 15–66 ms, worst 537 ms cold (`service.name` + `status_code >= 500`); trace by ID ~0.1 s (first 0.7 s). Cold drill-down batch (5 searches + 10 trace-by-ID): 2 queriers 0.7 s + 1.1–1.2 s, **1 querier 0.7 s + 0.6–0.8 s** – no slower | keep vParquet5 + dedicated columns as is; with dashboards on span-metrics, querier count only matters for drill-down → **TEST can run far fewer queriers** |

Takeaways (query shape): every extra attribute in the filter costs a column scan; `||` fallbacks on optional attributes are the most expensive part, regex on a resource attribute costs the same whether it is `.*` or an alternation. Dashboard-side fix: render the filter from a variable so that `All` yields `true` instead of a regex (#11 – as fast as no clause).

Takeaways (read path): sharding/concurrency knobs don't help on this dataset – cost is CPU in the queriers (~75 CPU-s per cold burst) driven by query shape. Refreshes of a "last N" dashboard are cheap except for the newest data and the block at the window start, so the query shape (#5) is what decides perceived speed.

Recommendations for TEST (speed + cost), from #12–#14:
- Dashboards on span-metrics PromQL (#12): ~0.2 s instead of ~7 s, and no querier CPU per refresh.
- Native histograms only, no size metric (#13): −88 % `traces_*` series, more accurate P99.
- Read path sized for drill-down only (#14): fewer queriers (6 × 4 CPU / 8 Gi is far more than needed), smaller parquet-page memcached (2 × 4 GB).
- Remove the unreferenced memcached `shared` (3 replicas).
- Consider retention shorter than 720h; dashboards no longer read old blocks.
- Optional: span-metrics filter policies (e.g. drop producer/internal spans, ≈ 8.5 % of span-metrics series) if Mimir cost matters.

Notes for #10: Mimir had to be restarted (stuck after the earlier VM OOM, empty since 12:52), so span-metrics only cover a short load after the restart, not `ds-6m`; PromQL cost is per series × samples, so a full hour of data at the 15 s collection interval is still small. Span-metrics already carry all dimensions the panels filter on (`service_namespace`, `http_*`, `messaging_*`, `status_code`, `span_kind`); "Top 15 failed Kafka consumer operations" returned 0 series because the generator emits no failed consumer spans. Not 1:1: span-metrics count every span (no sampling issue here), the TraceQL legacy fallbacks are not modelled.
