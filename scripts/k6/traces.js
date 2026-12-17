// Synthetic traces: generic services and topics, templates = all combinations.
// Covers the services dashboard filters: HTTP server/client spans (2xx/4xx/5xx), Kafka send/process spans,
// resource service.namespace (each service gets one namespace, round-robin).
// Env: ENDPOINT (otel-collector:4317), RATE traces/s (100), DURATION (10m), VUS (50),
//      SERVICES, TOPICS, NAMESPACES (csv).
import tracing from 'k6/x/tracing';

const csv = (v, d) => (v || d).split(',').map((s) => s.trim()).filter(Boolean);
const SERVICES = csv(__ENV.SERVICES, 'service-a,service-b,service-c,service-d,service-e,service-f');
const TOPICS = csv(__ENV.TOPICS, 'topic-1,topic-2,topic-3');
const NAMESPACES = csv(__ENV.NAMESPACES, 'tenant-a,tenant-b,tenant-c');
const ROUTES = ['/items', '/items/{id}', '/orders'];
const RATE = parseInt(__ENV.RATE || '100');
const VUS = parseInt(__ENV.VUS || '50');

// Share of traces per flow kind.
const WEIGHTS = { http: 60, kafka: 35, http4xx: 3, http5xx: 2 };

export const options = {
    scenarios: {
        traces: {
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1s',
            duration: __ENV.DURATION || '10m',
            preAllocatedVUs: VUS,
            maxVUs: VUS * 4,
        },
    },
};

const client = new tracing.Client({
    endpoint: __ENV.ENDPOINT || 'otel-collector:4317',
    exporter: tracing.EXPORTER_OTLP,
    tls: { insecure: true },
});

const pick = (a) => a[Math.floor(Math.random() * a.length)];
const ns = (svc) => NAMESPACES[SERVICES.indexOf(svc) % NAMESPACES.length];
const defaults = { randomAttributes: { count: 2, cardinality: 20 } };

function server(svc, method, route, code) {
    const attributes = { 'span.kind': 'server', 'http.request.method': method, 'http.route': route, 'url.path': route };
    if (code) attributes['http.response.status_code'] = code;
    return { service: svc, name: `${method} ${route}`, attributes, attributeSemantics: tracing.SEMANTICS_HTTP, duration: { min: 5, max: 800 } };
}

function httpClient(svc, method) {
    return { service: svc, name: method, attributes: { 'span.kind': 'client', 'http.request.method': method }, attributeSemantics: tracing.SEMANTICS_HTTP };
}

function kafka(svc, kind, topic, parentIdx) {
    const attributes = {
        'span.kind': kind,
        'messaging.system': 'kafka',
        'messaging.operation.type': kind === 'producer' ? 'send' : 'process',
        'messaging.destination.name': topic,
    };
    if (kind === 'consumer') attributes['messaging.consumer.group.name'] = svc;
    return { service: svc, name: `${kind === 'producer' ? 'send' : 'process'} ${topic}`, parentIdx, attributes, duration: { min: 1, max: 2000 } };
}

function template(spans) {
    return new tracing.TemplatedGenerator({
        defaults,
        spans: spans.map((s) => Object.assign(s, { resource: { attributes: { 'service.namespace': ns(s.service) } } })),
    });
}

// caller -> callee over HTTP; code = status of the callee (and caller) server span.
function httpFlow(caller, callee, code) {
    const method = code ? 'GET' : pick(['GET', 'POST']);
    const route = pick(ROUTES);
    return template([
        server(caller, method, route, code),
        httpClient(caller, method),
        server(callee, method, route, code),
        { service: callee, name: 'SELECT', attributeSemantics: tracing.SEMANTICS_DB },
    ]);
}

// producer (HTTP entry) -> topic -> consumer
function kafkaFlow(producer, topic, consumer) {
    return template([
        server(producer, 'POST', '/orders'),
        kafka(producer, 'producer', topic, 0),
        kafka(consumer, 'consumer', topic, 1),
    ]);
}

const pairs = SERVICES.flatMap((a) => SERVICES.filter((b) => b !== a).map((b) => [a, b]));
const generators = {
    http: pairs.map(([a, b]) => httpFlow(a, b)),
    http4xx: pairs.map(([a, b]) => httpFlow(a, b, 404)),
    http5xx: pairs.map(([a, b]) => httpFlow(a, b, 500)),
    kafka: TOPICS.flatMap((t) => pairs.map(([p, c]) => kafkaFlow(p, t, c))),
};
const kinds = Object.keys(WEIGHTS);
const total = kinds.reduce((s, k) => s + WEIGHTS[k], 0);

function pickKind() {
    let r = Math.random() * total;
    for (const k of kinds) {
        if ((r -= WEIGHTS[k]) < 0) return k;
    }
    return kinds[0];
}

export default function () {
    client.push(pick(generators[pickKind()]).traces());
}

export function teardown() {
    client.shutdown();
}
