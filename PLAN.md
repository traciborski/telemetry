# Plan: Tempo 3.x + Kafka – baseline z TEST, benchmarki, strojenie dashboardu

Cel: zmierzyć i przyspieszyć zapytania TraceQL metrics z dashboardu serwisów (`elements-universal-otel`) przy milionach spanów.
Kolejność: **najpierw odtworzyć to, co mamy na środowisku (baseline), potem poprawiać i benchmarkować**.
Wyniki: `BENCHMARKS.md` (root). POC – bez dyplomacji: danych ile wejdzie, zero limitów ingestu.

## Decyzje
- Tempo w trybie microservices, Kafka = istniejąca Redpanda. `tempo-2` (payload) usuwamy.
- Baseline = konfiguracja `tempo-dev` z PT.HelmCharts, gałąź `AB2250142-refactor-monitoring-components`
  (PR 314791, commit `2c0ed2e`), plik `first-party/tempo-distributed/values.tech-dev-elements.yaml`.
- Ruch: k6 `xk6-client-tracing` prosto do Collectora; `scripts/load.ps1` (pwsh) tylko do kalibracji realnym flow.
- Dwa dashboardy: (A) serwisów = kopia `observability/grafana/dashboards/elements-universal-otel.json` + `.spec.md`,
  1:1 z PT.HelmCharts `feature/2231857-dashboard-otel` @ `e8029fb2` (commit, bez lokalnych niezacommitowanych zmian); (B) stacku (tempo-mixin).
- Spec `docs/tempo-architecture.md` – zwięzły, techniczny, w syncu z compose/`tempo.yaml`.
- Wyniki względne (przed/po na tej samej maszynie), nie absolutne – lokalnie nie odtworzymy 6 querierów × 4 CPU.

## Konfiguracja TEST (tempo-dev) – punkt odniesienia
| Obszar | Wartość |
|---|---|
| Wersja | Tempo **3.1.1** (chart tempo-distributed 4.4.1), multitenancy on, backend Azure Blob |
| Blok | **vParquet5**; dedicated columns: resource `service.namespace`; span `http.request.method`, `http.response.status_code` (int), `messaging.system`, `messaging.operation`, `messaging.operation.type` |
| Kafka | topic `tempo-dev-traces`, **3 partycje** → block-builder i live-store = 3 repliki (wymóg chartu) |
| Repliki | distributor 3, querier **6** (4 CPU/8Gi), query-frontend 2, backend-worker 3, gateway 3 |
| Query-frontend metrics | `target_bytes_per_job: 200MB`, `interval: 30m`, `max_duration: 0` (bez limitu), `concurrent_jobs` domyślne |
| Querier | `search.query_timeout: 60s` |
| Cache | memcached osobno per rola: shared, bloom (2GB), parquet-footer (1GB), frontend-search (1GB), parquet-page (2×4GB) |
| Metrics-generator | span-metrics + service-graphs, native histograms `both`, wymiary jak dedicated columns → remote_write Mimir |
| Retencja | 720h |

Różnice vs `values.tech-elements.yaml` (druga instancja): querier 2, `max_duration: 24h`, brak dedicated columns i metrics-generatora.
**Do potwierdzenia:** czy „TEST” = instancja `tempo-dev` (values.tech-dev-elements).

## Etap 1 – Baseline: odtworzenie TEST lokalnie
**Status: ✅ zrobione (wraz z Etapem 3 – provisioning dashboardu, Etapem 4 – generator k6, i `scripts/bench.ps1`).**
Ustalenia z wdrożenia:
- Render: `observability/tempo-baseline/{tempo,overrides}.rendered.yaml` (procedura w `docs/tempo-architecture.md`).
- Redpanda ignoruje `auto_create_topic_default_partitions` → topic z 1 partycją → distributor: „invalid record partitioning choice”.
  Fix: `redpanda-init` tworzy/rozszerza `tempo-traces` do 3 partycji.
- Lokalnie: querier 2, distributor 1, query-frontend 1, backend-worker 1; bez gatewaya i shared memcached (nieużywany w configu TEST).
- Dashboard: jeden plik `observability/grafana/dashboards/elements-universal-otel.json` = upstream ze zmienionymi tylko zmiennymi
  (Environment=`POC`; Namespace/Apps/ConsumerGroups/ProduceTopics → CustomVariable; bez Infinity, Team i KafkaUI). Panele 1:1.
  Nazwy datasource'ów `Tempo POC` itd. są wymagane przez regex `^Tempo ${Environment}$` w dashboardzie.
- Generator `scripts/k6/traces.js`: ogólne `service-a..f`, `topic-1..3`, szablony = kombinacje (HTTP pary, Kafka producer×topic×consumer).
- Generator nie umie oznaczyć spanów consumer jako error → panele „failed Kafka consumer” = 0 na syntetyku.
- Windows: `localhost` dodaje ~2 s na request (próba `::1`) → bench używa `127.0.0.1`.
- Ingest: limity z TEST (30 MB/s, 10k traces) zdjęte w `overrides.defaults.ingestion`. Collector z domyślnym exporterem
  (10 consumerów × batch 1024) stoi na ~28k spans/s; `sending_queue` 100 consumerów → ~43k spans/s (0 discarded).
  Większe batche (4096+) łamią limit 1 MB batcha Redpandy; duża kolejka (2000) zapchała RAM VM (OOM całego podmana).
  k6 bezpośrednio do distributora jest wolniejsze (~5k spans/s).
- Brak w Etapie 1: backfill dla 6h/24h (dane trzeba generować w czasie rzeczywistym), zbiór referencyjny i pierwszy baseline (Etap 6).

1. Wyrenderować pełny `tempo.yaml` z chartu: `helm template` w kontenerze (`alpine/helm`) na gałęzi PR
   → zapisać jako `observability/tempo-baseline.rendered.yaml` (źródło prawdy, z czego wycinamy config lokalny).
2. `observability/tempo.yaml` = render z podmianami tylko środowiskowymi: Kafka → `redpanda:9092` bez SASL, Azure → Azurite,
   adresy memcached/mimir → compose. Wartości strojenia 1:1 z TEST. Każdą różnicę opisać w specu.
3. `docker-compose.yml`: Tempo **3.1.1** (jak TEST); `tempo-distributor`, `tempo-live-store-0..2`, `tempo-block-builder-0..2`,
   `tempo-query-frontend` (3200), `tempo-querier` (skalowany, np. 2), `tempo-backend-scheduler`, `tempo-backend-worker`,
   `tempo-metrics-generator`, memcached per rola (shared, bloom, parquet-footer, frontend-search, parquet-page).
   `redpanda-init`: topic z **3 partycjami**. Z `azurite-init` usunąć `tempo-traces-2`.
4. Collector: usunąć `otlp/tempo2` + `traces/tempo2_full`; eksport → `tempo-distributor:4317`.
5. Grafana: datasources `Tempo POC` / `Loki POC` / `Prometheus POC`, usunąć `Tempo 2`.
6. Weryfikacja: `tempo_live_store_ready`, `tempo_block_builder_owned_partitions`, `tempo_ingest_group_partition_lag_seconds`,
   trace z POST /orders w Explore.
7. Opcjonalnie później: upgrade 3.1.1 → 3.1.2 jako osobny eksperyment z pomiarem.
8. Memcached: ta sama topologia ról co TEST (shared, bloom, parquet-footer, frontend-search, parquet-page), ale **małe rozmiary**
   (np. 128–512 MB) – zbiór danych lokalnie jest mały; liczy się zachowanie, nie pojemność. Polecenie `flush_all` do zimnych pomiarów.
9. Dashboard wdrażany automatycznie przez provisioning Grafany przy `compose up` (Etap 3 wchodzi razem z Etapem 1).

## Etap 2 – Serwisy pod dashboard
1. **`service.namespace`** (w k8s ustawia platforma, tu doklejamy): `OTEL_RESOURCE_ATTRIBUTES=service.namespace=<ns>`
   per serwis w compose (`ResourceBuilder.CreateDefault()` czyta tę zmienną dla trace'ów, metryk i logów).
   Dwa namespace'y (np. `poc-orders`, `poc-notifications`). Zapas: `resource` processor w Collectorze.
2. **Nowsza semconv + pakiety OTel:** bump pakietów OpenTelemetry (skill `bump-deps`); ręczne atrybuty Kafki →
   `messaging.operation.type` (`process`/`send`), `messaging.operation.name`, `messaging.destination.partition.id`,
   `messaging.kafka.offset`; usunąć legacy `messaging.operation` (`KafkaConsumerWorker`, `KafkaProducer`, `OutboxWorker`).
3. HTTP (`http.response.status_code`, `http.request.method`) i `span:kind` – bez zmian (sprawdzić po bumpie).

## Etap 3 – Grafana i dashboard serwisów
1. Grafana przypięta do wersji ze wsparciem **dashboard v2** + provisioning plikowy v2 (feature toggles do sprawdzenia; zapas: import API).
2. Kopia (wersja e8029fb2 – akceptuje też legacy `http.method`/`messaging.operation`, Namespace=All obejmuje spany bez namespace) → edytowana w miejscu: Environment = `POC`;
   Apps/ConsumerGroups/ProduceTopics (Infinity) i Namespace (`kube_pod_info`) → CustomVariable z naszymi wartościami. **Zapytania bez zmian.**
3. Infrastructure – pusta (OK). Panele Kafka z metryk – TODO (kafka-exporter).

## Etap 4 – Generator ruchu i zbiór danych
- k6 `xk6-client-tracing` → Collector (`scripts/k6/traces.js`): serwisy/topiki/namespace'y z env (csv), szablony = kombinacje
  HTTP caller→callee (2xx/4xx/5xx) i Kafka producer→topic→consumer; wagi rodzajów flow w `WEIGHTS`.
- **Zbiór referencyjny:** stały skrypt + parametry (rate, czas, % błędów) → znana liczba spanów (np. 5 mln / 1h). Zapisany w `BENCHMARKS.md`.
  Powtarzalność: czyste volumeny przed każdym zbiorem albo snapshot volumenu Azurite.
- Do sprawdzenia: backfill starszych timestampów (zakres 24h bez 24h generowania) – czy k6/Tempo to przyjmą.
- `scripts/load.ps1` – opakowany `Invoke-RestMethod` (`ForEach-Object -Parallel`) do porównania realnych trace'ów z syntetycznymi.

## Etap 5 – Obserwowalność stacku (dashboard B)
- Collector `prometheus` receiver: `/metrics` komponentów Tempo, memcached, Collector, Redpanda → Mimir.
- Dashboard stacku (tempo-mixin Writes/Reads/Resources, przycięty) w provisioningu.

## Etap 6 – Benchmark
**Status: ✅ baseline zrobiony** (zbiór `ds-6m`, wyniki w `BENCHMARKS.md`). Dashboard na zimno ~7 s; pojedyncze zapytanie 0,6–1,2 s
→ wąskim gardłem jest równoległość 15 zapytań (read path), nie pojedyncza querka. Bench na stałym oknie (`-End`), dane tylko z backendu.

Główna metoda: **strzały do Tempo API**, nie klikanie dashboardu (powtarzalne, per zapytanie, bez przeglądarki).
- `scripts/bench.ps1`: wyciąga zapytania Tempo z JSON-a dashboardu, podstawia zmienne (All / konkretny serwis / namespace),
  woła query-frontend bezpośrednio (`/api/metrics/query_range` lub `/api/metrics/query` dla paneli instant –
  typ i `step` brane z panelu tak jak liczy je Grafana), nagłówek `X-Scope-OrgID`, N powtórzeń.
- Dwa tryby: **pojedynczo** (koszt każdego zapytania) i **burst** – wszystkie ~16 zapytań równolegle = symulacja otwarcia dashboardu.
- Główna liczba: **zimny cache** (`flush_all` memcached przed każdym przebiegiem) = pierwsze otwarcie dashboardu.
  Ciepły cache mierzony osobno – frontend-search cache potrafi zwrócić wyniki prawie natychmiast i zakłamałby porównanie.
- Dashboard w Grafanie tylko jako sanity check (czas pełnego załadowania, chrome-devtools) przy baseline i przy wynikach końcowych.
- Macierz: zakres **15m / 1h / 6h / 24h** × dane **świeże (live-store)** / **historyczne (bloki po flush + kompakcji)**
  × cache **zimny** / **ciepły**.
- Metryki per zapytanie: p50/p95/max czasu, błędy/timeouty, bajty przeczytane (`inspectedBytes`/`totalJobs` z odpowiedzi),
  plus CPU/RAM querierów i hit-rate cache z Etapu 5. Dodatkowo czas pełnego załadowania dashboardu (Grafana, chrome-devtools trace).
- `BENCHMARKS.md`: środowisko (maszyna, wersje, repliki), zbiór danych, tabela **baseline**, potem po jednym wpisie na eksperyment:
  zmiana → wynik vs baseline → decyzja (zostaje / odrzucamy / przenieść na TEST).

## Etap 7 – Eksperymenty (każdy: jedna zmiana, pomiar vs baseline)
**Status: 🟡 w toku** – wyniki w `BENCHMARKS.md` → Experiments (#0–#14). Wnioski do tej pory:
- Koszt to CPU querierów (~75 CPU-s na zimne otwarcie dashboardu), a nie kolejkowanie; `target_bytes_per_job` i `max_concurrent_queries` nic nie dają (#6, #7).
- Kształt zapytań: bez klauzuli namespace, bez regexu Apps przy All i bez fallbacków legacy → −35 % (7,0 → 4,6 s) (#1–#5). `=~ ".*"` nie pomaga, `true &&` pomaga (#3, #11), więc przy All zmienna powinna dawać `true` zamiast regexu.
- Cache wyników jobów działa dla bloków w całości w oknie (~0,2 s), a nie działa dla bloku na krawędzi okna ani dla live-store'ów (#8, #9).
- Span-metrics PromQL: ~0,2 s za cały dashboard, niezależnie od wolumenu (#10). Dashboard przepięty: wszystkie panele "Spans" to PromQL na `traces_spanmetrics_*` (#12). Histogramy native zamiast classic: −88 % serii, dokładniejszy P99 (#13). Parquet (vParquet5 + dedicated columns) OK, drill-down szybki także na 1 querierze (#14) – rekomendacje dla TEST w `BENCHMARKS.md`.

1. **Dedicated columns** – na TEST już są; zmierzyć ich realny zysk (wyłączyć → porównać); sprawdzić czy `tenant.id`, `span:name`-owe filtry też warto. *(nie robione – wymaga ponownego załadowania danych)*
2. **Filtry regex** `=~ "^(...)$"` przy All vs `=` / brak filtra. ✅
3. **Sharding TraceQL metrics:** `target_bytes_per_job`, `interval`, `concurrent_jobs`, liczba querierów, `concurrent_blocks`. ✅ (bez zysku)
4. **Cache:** rozmiary/role memcached, hit-rate vs latency. ✅
5. **Live-store vs bloki:** zakres zapytania, `blocklist_poll`, kompakcja (liczba bloków).
6. **Zapis:** partycje ↔ block-builderzy/live-store, Redpanda `--smp 1` (współdzielona z aplikacją), `consume_cycle_duration`, batch Collectora.
7. **Limity per tenant** – podnieść, żeby nie maskowały wyników.
8. **Span metrics zamiast TraceQL metrics:** ✅ zmierzone (#10), dashboard przepięty na PromQL (#12, ~0,2 s). Na TEST metrics-generator już produkuje span-metrics z wymiarami dashboardu.
   Wariant dashboardu z panelami PromQL (`traces_spanmetrics_*`) vs oryginał – czas ładowania i kardynalność serii w Mimirze.
   Porównać też Collector `spanmetrics` connector. Ograniczenia: brak drill-downu, metryki tylko od włączenia.
9. **Upgrade 3.1.1 → 3.1.2** (lub nowszy).

## Etap 8 – Dokumentacja
- `docs/tempo-architecture.md`: diagram, tabela komponentów, kluczowe parametry, różnice lokalne vs TEST, metryki zdrowia.
- `.github/copilot-instructions.md`: zmiana compose/`tempo.yaml` ⇒ aktualizacja specu; wynik eksperymentu ⇒ wpis w `BENCHMARKS.md`.
- README: Tempo 3.x, brak Tempo 2, generator, benchmark, dashboardy.

## TODO / poza zakresem
- `kafka-exporter` dla paneli Kafka z metryk. Zakładka Infrastructure (k8s).

## Ryzyka
- Zasoby Podmana: ~20 kontenerów Tempo/memcached + stack (min. 8 GB RAM dla VM); repliki querierów zredukowane.
- Provisioning dashboard v2 z pliku.
- Bump pakietów OTel może zmienić nazwy atrybutów auto-instrumentacji.
- Backfill danych dla zakresów 6h/24h.
- **Azurite jako object storage** (jednowątkowy Node.js) może być wąskim gardłem odczytu bloków, którego na Azure Blob nie ma →
  zimne zapytania historyczne lokalnie wolniejsze niż na TEST. Kontrola: metryki czasu odczytu backendu; ew. eksperyment z MinIO.
- Lokalnie 1–2 queriery vs 6×4 CPU na TEST: zapytania 24h po milionach spanów mogą trafiać w `query_timeout: 60s`.

