// Asserts what one e2e app sent to the spec's mock ingest: node check.mjs <mock url> <order route> <panic route>
const [mock, route, panicRoute] = process.argv.slice(2);
const requests = await (await fetch(`${mock}/__requests`)).json();
const trace = '4bf92f3577b34da6a3ce929d0e0e4736';
const failures = [];
const expect = (ok, what) => { if (!ok) failures.push(what); };

const bodies = (path) => requests.filter((r) => r.path === path).map((r) => r.body);
const flat = (attrs = []) => Object.fromEntries(attrs.map(({ key, value }) => [key, Object.values(value)[0]]));
const otlp = (path, kind, list) => bodies(path).flatMap((b) => b[`resource${kind}`].flatMap((r) => r[`scope${kind}`].flatMap((s) => s[list].map((x) => ({ ...x, attributes: flat(x.attributes), resource: flat(r.resource.attributes) })))));

for (const r of requests.filter((r) => r.path.startsWith('/v1/') && !r.path.startsWith('/v1/check-ins') && r.path !== '/v1/config')) {
  const extra = Object.keys(r.headers).filter((h) => h.startsWith('x-') && h !== 'x-tasalio-key');
  expect(r.headers['x-tasalio-key'] && extra.length === 0, `${r.path} carries the key and no other x- header`);
}

const errors = bodies('/v1/errors').flatMap((b) => b.errors);
const panic = errors.find((e) => e.exceptions[0].value === 'kaboom');
expect(panic?.mechanism.type === 'panic' && panic.mechanism.handled === false, 'the panic is an unhandled panic error');
expect(panic?.context?.$route === panicRoute, `the panic carries $route ${panicRoute}`);
expect(panic?.exceptions[0].stack?.at(-1)?.in_app === true, 'the panic stack ends in the app');
const logged = errors.find((e) => e.exceptions[0].value === 'card declined');
expect(logged?.mechanism.type === 'logger', 'an error log becomes an error');
expect(logged?.trace_id === trace && logged?.device_id === 'e2e-device' && logged?.session_id === 'e2e-session' && logged?.user_id === 'e2e-user', 'the error carries the trace and identity');

const events = bodies('/v1/batch').flatMap((b) => b.batch);
const event = events.find((e) => e.name === 'order_viewed');
expect(event?.device_id === 'e2e-device' && event?.user_id === 'e2e-user' && event?.payload.$route === route && event?.payload.order === '42', 'the event carries identity and route');
expect(bodies('/v1/batch').flatMap((b) => b.identify ?? []).some((i) => i.user_id === 'e2e-user' && i.device_id === 'e2e-device' && i.$set?.plan === 'pro'), 'identify links the device');

const logs = otlp('/v1/logs', 'Logs', 'logRecords');
const log = logs.find((l) => l.body.stringValue === 'loading order');
expect(log?.traceId === trace && log?.attributes['device.id'] === 'e2e-device' && log?.attributes.order === '42', 'the log carries the trace and identity');
expect(log?.resource['service.name']?.startsWith('e2e-'), 'logs carry service.name');

const spans = otlp('/v1/traces', 'Spans', 'spans');
const server = spans.find((s) => s.name === `GET ${route}`);
expect(server?.kind === 2 && server?.traceId === trace && server?.parentSpanId === '00f067aa0ba902b7', 'the request span continues the incoming traceparent');
expect(server?.attributes['http.route'] === route && server?.attributes['user.id'] === 'e2e-user', 'the request span has its route and user');
const inner = spans.find((s) => s.name === 'load order');
expect(inner && inner.parentSpanId === server?.spanId, 'StartSpan nests under the request');
const client = spans.find((s) => s.kind === 3);
expect(client && client.parentSpanId === inner?.spanId, 'the outgoing request is a CLIENT span under it');
const ping = spans.find((s) => s.kind === 2 && s.name.endsWith('/ping'));
expect(ping?.traceId === trace && ping?.parentSpanId === client?.spanId, 'the called service continues the trace');

const pings = requests.filter((r) => r.path.startsWith('/v1/check-ins/e2e-token'));
expect(pings.length === 2 && pings[0].path.endsWith('/start') && pings[1].query.rid === pings[0].query.rid, 'a heartbeat sends start and finish with one run id');

if (failures.length) {
  console.error(`FAIL ${route}\n - ${failures.join('\n - ')}`);
  process.exit(1);
}
console.log(`ok: ${requests.length} requests from the ${route} app`);
