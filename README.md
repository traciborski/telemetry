# Telemetry POC

4 serwisy + pełny stos Grafany (Loki/Tempo/Mimir na Azure Blob/Azurite) + Kafka + Redis + Elasticsearch + SQL Server.

## Flow
- **ServiceA** - `POST /orders {product, quantity}` → persists Order + OutboxMessage in SQL Server (one transaction) → background `OutboxPublisherService<AppDbContext>` (from `Shared.Outbox`) polls and publishes `orders.created` to Kafka (transactional outbox pattern).
- **ServiceB** - konsumuje `orders.created`, podbija licznik w Redisie, publikuje `orders.processed`.
- **ServiceC** - konsumuje `orders.processed`, woła ServiceD (z retry), indeksuje w Elasticsearch, ma buga z mieszaniem tenantow.
- **ServiceD** - `POST /notifications`, ~1/10 requestów rzuca wyjątek (500), reszta odpytuje SQL Server (`SELECT GETDATE()`).
- **Shared.Telemetry** - konfiguracja OTel (logi/trace/metryki, eksport OTLP) dla wszystkich serwisów.
- **Shared.Messaging** - kontrakty + `KafkaProducer`/`KafkaConsumerBackgroundService<T>` z propagacją trace-context.
- **Shared.Messaging2** - alternatywny producer/consumer (`KafkaProducer2`/`KafkaConsumerWorker2<T>`) oparty o bibliotekę [KafkaFlow](https://github.com/Farfetch/kafkaflow) zamiast gołego `Confluent.Kafka`. Osobny projekt, bo KafkaFlow ma inny model (jeden wspólny bus/`AddKafka` per proces, własną abstrakcję headerów `IMessageHeaders`) i inny zestaw zależności - `MessagingTelemetryMiddleware` odtwarza konwencje z `MessagingTelemetry` (ten sam ActivitySource `Messaging.Kafka`, te same tagi) dla spójnych dashboardów, ale sam adapter do headerów KafkaFlow musiał powstać od nowa. Na razie tylko biblioteka, nieużywana w żadnym serwisie.
- **Shared.Outbox** - transactional outbox

## multi tenancy
- **Wymagany header**: kazdy request HTTP musi miec `tenant-id` (poza `/health`). `TenantTelemetryExtensions.UseTenantTelemetry()` czyta go i rzuca wyjatek jak go nie ma - zadnego domyslnego tenanta.
- **Gdzie sie to ustawia**: wartosc headera ląduje jako tag na aktualnym `Activity` (`tenant.id`) i w `logger.BeginScope` - bez OTel Baggage, bez W3C `baggage` header. `tenant-id` header to jedyny kontrakt/zrodlo prawdy miedzy serwisami.
- **HTTP → HTTP**: `AddTenantPropagation()` na wychodzacym `HttpClient` czyta tag `tenant.id` z aktualnie aktywnego `Activity` i nadpisuje nim `tenant-id` w wychodzacym requescie (ServiceC → ServiceD), nieważne co tam bylo wczesniej.
- **HTTP/worker → Kafka**: `KafkaProducer.PublishAsync` bez headerow (nowa wiadomosc) czyta tenanta z tagu na aktualnym spanie (`MessagingTelemetry.RequireCurrentTenantId()`, czytane PRZED odpaleniem wlasnego child-spana) i zapisuje go jako `tenant-id` header. Wariant z istniejacymi headerami (relay z outboxa) czyta tenanta wprost z tych headerow - bez ambientnego stanu.
- **Kafka → consumer/outbox**: `KafkaConsumerWorker` i `OutboxWorker` czytaja `tenant-id` z headera wiadomosci i tagują nim bezposrednio (`SetTag`) nowo tworzony `Activity` - zero automatycznej propagacji do spanow, ktorych nie tworzymy sami (ASP.NET Core/HttpClient/EF Core/Elastic.Transport nie dostają tego taga).
- W skrocie: `tenant.id` to zwykly tag ustawiany jawnie na kazdym spanie, ktory sami tworzymy, plus pole w logach. Jedynym zrodlem prawdy dla propagacji miedzy serwisami jest header `tenant-id` - bez drugiego, rownoleglego kanalu do porownywania. Wykrywanie bugow typu "tenant mixing" (patrz ServiceC) odbywa sie przez query/alert na `tenant.id` w obrebie jednego `trace_id` (Tempo/Grafana), nie przez runtime-assercje w kodzie.

## Stack OTL

| Sygnał  | Backend | Storage | UI 
|---------|---------|---------|-------------------
| Traces  | Tempo (`tempo-1` + `tempo-2`) | Blobs   | Grafana 
| Logs    | Loki    | Blobs   | Grafana 
| Metrics | Mimir   | Blobs   | Grafana 

### Dwa backendy Tempo (tempo_1 / tempo_2)
Każdy request HTTP taguje swój span atrybutem `payload` (metoda, path, headery, body) - patrz `Shared.Telemetry.RequestPayloadTelemetryExtensions.UseRequestPayloadTelemetry()`. Kolektor OTel routuje trace'y na podstawie obecności tego taga:
- span **bez** `payload` -> tylko do `tempo-1` (bez zmian),
- span **z** `payload` -> do `tempo-1` (z wyciętym tagiem `payload`) ORAZ do `tempo-2` (pełny, z payloadem).

W Grafanie skonfigurowane są dwa źródła danych Tempo: `Tempo` (tempo-1, zredagowany) i `Tempo 2` (tempo-2, pełny payload).

### Envoy przed ServiceA
Cały zewnętrzny ruch do ServiceA idzie przez `envoy` (port `8081`, wcześniej należący do samego ServiceA; ServiceA ma teraz dodatkowo debugowy port `8091` z pominięciem Envoya). Envoy ma wbudowany tracer `envoy.tracers.opentelemetry`, który eksportuje span bezpośrednio (OTLP/gRPC) do `otel-collector:4317`:
- brak nagłówka `traceparent` w requeście -> Envoy zaczyna nowy trace (root span `service.name=envoy-service-a`),
- `traceparent` obecny -> Envoy dołącza się jako kolejny span w tym samym trace i propaguje go dalej do ServiceA.

Ruch między pozostałymi serwisami (Kafka, ServiceC → ServiceD) nie przechodzi przez Envoya.

Envoy loguje też access logi (JSON) na stdout z czasem trwania requestu (`duration_ms`, czas z access logów Envoya - osobny od czasu trwania widocznego w trace/Tempo, choć wartości są zbliżone):
```powershell
podman logs -f envoy
```
Przykładowy wpis: `{"method":"POST","path":"/orders","response_code":202,"duration_ms":24,"upstream_service_time_ms":"23","traceparent":"00-...-...-01", ...}`.

## Uruchamianie

```powershell
podman compose up -d --build --force-recreate

podman compose up -d --build service-a service-b service-c service-d
```

## Testy
```powershell
1..50 | ForEach-Object { Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8081/orders" -ContentType "application/json" -Body '{"product":"Widget","quantity":3}' }

1..200 | ForEach-Object { Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8081/orders" -Headers @{"tenant-id" = (1..5 | Get-Random)} -ContentType "application/json" -Body (@{ product = "Widget-$(1..3 | Get-Random)"; quantity = (1..10 | Get-Random) } | ConvertTo-Json) }
```

## Podsumowanie
* Libki nie powinny robic logow, tylko trace'y (a np replicator?)
* OTel Span (in Traces) = AppInsights Dependency OR Request = .NET Activity
* Serilog niepotrzebny
* mozna zrobic SetStatus i RecordException na Trace'ach
* tooling / dashboards / guidelines needed
  * no kusto => LogQL + PromQL + TraceQL
* Kafka propaguje `ActivityContext`; Baggage nie jest używane - tenant.id to zwykly tag + explicit `tenant-id` header
* koszty ingestii, bez samplingu chyba mozliwe
* time / memory costs for searching logs and traces
 * search traces by trace id or tags
 * search logs by indexed fields (defined in default_resource_attributes_as_index_labels or custom)
* multi-tenancy?
* czasem tracing mozna wylaczac
* mozna miec customowe metryki
* exemplare
* exclude'y
* 

## Słowniczek
ActivitySource - zrodlo ktore trzeba zarejestrowac
Activity — To jest Twój Span
ActivityContext — Dowód osobisty śladu, albo paszport
Baggage — Bagaż podręczny
PropagationContext = ActivityContext + Baggage
Exemplar - kładka miedzy trace'ami a metrykami

### Konwencje w kodzie
InjectTraceContext = przywracamy przerwany trace  
ExtractTraceContext = zrzucamy trace do slownika czy headera

