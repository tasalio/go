# Changelog

## Unreleased

- OTel mode: errors, logs, events, check-ins, `Inject` and outgoing `traceparent` take the trace id, span id and sampled flag of the active OpenTelemetry span; before, the flag was always `00` and outgoing requests carried the SDK's own trace id. `UseTraceContext`'s function also returns the sampled flag, so `otel` needs this core.

## 0.4.0

Implements SDK spec 1.6.0.

### Behaviour

- Events carry the `trace_id` and `span_id` of the request or job they were made in.
- Outgoing requests: a `traceparent` the app set under any case of its name is kept; the app's `baggage` keeps its members and gains `tasalio.*` once; no identity sends no `baggage`; a URL target matches only up to a `/`, `:`, `?` or `#` after it, never a longer host.
- New `Inject(ctx)` and `ScopeFromHeaders(ctx, headers)` carry a unit's trace and identity into a job or message.
- OTLP: a `403` holds logs and spans for an hour and stops nothing else.
- Redaction: `url_userinfo` covers an empty user and an `@` in the password; letters-only `Basic` credentials are filtered.
- `HandleSignals` installs no handler outside unix, and never calls `os.Exit`.
- zerolog: `tasaliozerolog.Hook()` adds the trace and identity of a line's `Ctx(ctx)` as fields, and the writer links such a line, and its error, to that request. It needs this core release.

### Fixes

- A background flush cut by its deadline halves the batch and backs off instead of resending it in full.
- An error keeps the headers its request came with, while the app changes them on another goroutine.
- Gin, Echo and Fiber: a record made after the request ended keeps its route, not that of the request the framework reused the context for.
- Each request body has its own buffer: net/http could still be reading the last one.
- `StartHeartbeat` after `Stop` starts a new heartbeat; `Init` after `Close` builds a new client.
- A typed nil error is reported as its type with the value `<nil>`.
- `in_app` follows the build's module list, so `-trimpath` and vendored dependencies are not taken for the app; `gopkg.in/x.v3` names read right.
- zap flushes after a Fatal or Panic entry and `Sync` waits at most 2 s; zerolog's writer flushes when Fatal closes it; a fatal log line is `fatal`.
- Fiber flushes a panic before passing it on, since fasthttp recovers none.
- The SDK's memory of what it already logged is bounded.

## 0.3.1

### Behaviour

- Every span sent, OpenTelemetry's through `tasaliootel` included, has `url.full` and `http.url` reduced as URLs and `url.path` and `http.target` as paths after `BeforeSendSpan` (spec 1.5.1, section 19.5): `https://x.test/reset/abcdef0123456789abcdef?token=…` is sent as `https://x.test/reset/*`. Before, spans from OpenTelemetry instrumentations kept token-like path segments, filtered only by the value patterns.
- The integration modules require core v0.3.1, so installing any one of them brings the change.

## 0.3.0

Implements SDK spec 1.5.0.

### Breaking

- Heartbeats check in by handle. `CheckIn(ctx, handle, status, ...CheckInOptions)` replaces `CheckIn(ctx, token, status, runID)`; the run id is `CheckInOptions.RunID`. `WithHeartbeat` takes the same options. A 32-hex token still works in place of a handle and is pinged on its own URL without the key; anything else is a handle, sent to `POST /v1/check-ins` with the secret key.
- `Options.Heartbeats` is a `HeartbeatMode` instead of a `*bool`: `HeartbeatsOn`, `HeartbeatsOff`, or `HeartbeatsAll`, which also checks in every scheduled job; the zero value reads `TASALIO_HEARTBEATS` (`true`, `false` or `all`).
- `Options.LogLevel` is a `slog.Leveler` instead of a `slog.Level`. `LogLevel: slog.LevelWarn` still compiles; a zero `Options` now means "read `TASALIO_LOG_LEVEL`, else Info".
- A value of a type with a `String`, `Error`, `MarshalJSON` or `MarshalText` method is sent as its type name when it is a property, a trait, context, a tag, breadcrumb data or an attribute. Copying a record runs none of the app's code any more, so a value can no longer panic, block or leak through its own formatter. Pass the string you mean. Errors made by the standard library (`errors.New`, `fmt.Errorf`) keep their message, and a captured error and an Error log record's `error` attribute are read as before.
- The Echo and Fiber adapters call the app's error handler for a returned error inside the middleware and return nil, as the frameworks' own request loggers do. The span and the report now carry the status that handler chose; a middleware registered before the adapter sees a finished response instead of the error.

### Behaviour

- Redaction runs on every string the SDK sends: exception messages, source lines, breadcrumbs, properties, registered properties, traits, tags, context, span names and attributes, log bodies and attributes, heartbeat output. It runs after the `Before*` hooks, so a hook cannot bring a secret back, and before a long value is cut, so a secret that straddles the cut is still caught. New options `RedactValues`, `RedactEnvValues` (on by default) and `RequestHeaders`; `RedactedKeys` takes `/patterns/` and splits keys at acronyms (`AWSSecretKey`).
- With `SendDefaultPii` off, address headers are left out even when `RequestHeaders` names them.
- On `SIGTERM` and `SIGINT` the SDK flushes within `ShutdownTimeoutMs`, then lets the signal act as it did before: by default the process ends with the signal's own status. Go cannot see an app's own `signal.Notify`, so a program that shuts itself down gracefully must set `HandleSignals: tasalio.Ptr(false)` or `TASALIO_HANDLE_SIGNALS=false`; otherwise the signal reaches it a second time after the flush.
- Queues: `MaxQueueSize` defaults to 10,000 (1,000 before) and counts events, identifies and errors together; logs and spans each have a queue of their own and never push those out. New `MaxQueueBytes` (16 MiB) across all of them: the oldest span goes first, then the oldest log, then the oldest event, an error last. New `MaxBatchSize`; a batch halves after a timeout or a reset, not after a refused connection, and returns after an accepted request.
- Transport: `408` is retried like `503` and is no longer dropped, and a `408` or a `503` without `Retry-After` waits at least 10 s, a local floor an explicit `Flush` lifts; any `3xx` stops sending, whatever its body; a wait that ends is retried by itself rather than at the next flush interval; a request that got no answer is not tried again inside the same flush; a wait from `Retry-After` or `X-RateLimit-Categories` is at most an hour (a monthly cap six); an answer with `Content-Type: text/html`, and a `401` or `403` without ingest's JSON, is a network failure that keeps the queue for five minutes instead of dropping it or shutting the client down; `RequestTimeoutMs` is one deadline that includes compression; a reused connection that dies before any answer is replaced and the request sent once more inside that deadline; batches carry `sent_at`; an explicit `Flush` tries again at once what the SDK's own backoff was holding.
- `Call.EventID` and `Call.Timestamp` send a record with the caller's own id and time, so a retried job sends the same record again. An id that is not a UUID is replaced, with a warning.
- Heartbeats: a `Monitor` on a check-in creates or updates the heartbeat; `StartHeartbeat` for workers; each check-in is tried three times, a second and then two apart, in order; a `404` stops that handle for the life of the process; exit code 0 is `ok`, 1 to 255 a failure with the code, anything else a failure without one; failure output is the error's `Type: message`, redacted, its last 10,000 bytes; a failed run's error is reported once with `heartbeat.handle` and `heartbeat.run_id`; off when the environment is `development`, `dev`, `local`, `test` or `testing` unless `Heartbeats` is set.
- Logs: `LogLevel` reads `TASALIO_LOG_LEVEL` and takes `tasalio.LevelOff`; `MaxLogsPerSecond` (1,000, burst ten times that) drops the newest lines and counts them; an attribute holds 2 KiB (16 KiB for `exception.stacktrace`, `db.query.text` and `db.statement`), a record 128 attributes, a body 32 KiB; a record with no message carries its attributes as the body, and an Error record with an `error` attribute gets `exception.type` and `exception.message`.
- Errors: `MaxErrorsPerMinute` (100) caps the occurrences of one error sent a minute; `SourceContextLines`; source is read from regular files of at most 2 MiB, each line cut to 256 bytes and redacted; one failure reported from two places (a handler and an adapter) within two seconds is one error.
- A request from a crawler on the shared bot list makes no span. A `traceparent` or `baggage` header the app set on an outgoing request is kept. `host.name` is sent only with `ServerName`; `process.pid` is on every log and span batch. A span's end is measured on the monotonic clock.
- `RedactEnvValues` never adds `PWD` or `OLDPWD`: the working directory would filter every path in a stack.
- The release is detected in the 1.5.0 order (the hosting platform with `KAMAL_VERSION` after `SOURCE_VERSION`, then CI, then `GIT_COMMIT` and `BUILD_VCS_NUMBER`); an empty value and an unexpanded `$NAME` or `${NAME}` are skipped.
- `client_report.overhead` says what the SDK cost: `init_ms`, `queue_high_water`, `requests`, `bytes_raw` and `bytes_sent`, at most once a minute.

### Added

- `github.com/tasalio/go/cron`: `tasaliocron.AddFunc(c, spec, handle, fn)` adds a robfig/cron job that checks in to the heartbeat the app names, with its schedule as the monitor: a cron string as `schedule`, an `@every` as `interval_seconds`. `tasaliocron.Wrap(c)` adds jobs that check in by their own name under `HeartbeatsAll`. Jobs added any other way never check in.
- `Client.ScheduledJob` runs one run of a scheduled job for scheduler integrations: named jobs check in, every job under `HeartbeatsAll`, never one that runs more often than once a minute.
- `StartSpan` takes a `Call` whose `Attributes` are the span's.

### Performance

- `Track` allocates 2.2 KB a call (14.6 KB in 0.2.1) and the middleware 5.1 KB a request (23 KB): one gzip writer serves every request and OTLP attributes are encoded without a map each. `TestBudgets` holds the spec's budgets in CI, and every pull request's benchmarks are compared with its base branch.

### Fixes

- The Fiber adapters no longer read the request body. With `StreamRequestBody` the handler was left an empty stream.
- An adapter given its own client no longer warns that `Init` was not called.

## 0.2.1

### Fixes

- Tags, from `Options.Tags`, `SetTag` or a call's `Tags`, and traits passed to `Identify` or `SetTraits` now read `[Filtered]` under a key matching the redaction list or `RedactedKeys`, like properties, context, breadcrumb data, span and log attributes already did.
- Spans from an existing OpenTelemetry setup keep their `user.id`, `session.id` and `device.id`. `session.id` was sent as `[Filtered]` because it holds the word `session`; every other attribute is still redacted.

## 0.2.0

Implements SDK spec 1.4.0.

### Behaviour

- Breaking: the key is sent as `Authorization: Bearer <key>` instead of `X-Tasalio-Key`, on `/v1/config` too. Heartbeat pings still carry no key.
- An error's request headers are only `Accept`, `Accept-Language`, `Content-Length`, `Content-Type`, `Host`, `Referer` and `User-Agent`. Every other header is left out, including signature headers such as `Stripe-Signature` and `X-Hub-Signature-256`, which were sent before. With `SendDefaultPii` every header is sent, but one whose name holds `auth`, `token`, `secret`, `key`, `signature`, `cookie` or another sensitive term, or matches `RedactedKeys`, reads `[Filtered]`.
- An error's request URL and a request span's `url.path` are the route template, `/orders/{id}`, or else the path with ids, emails and tokens as `*`. The error's URL no longer carries the scheme and host.
- `Referer`, the `url.full` of `RoundTripper` spans, their `http` breadcrumbs and the URL in a `*url.Error` message lose their userinfo, query and fragment, with the path reduced the same way.

## 0.1.0

First release.
