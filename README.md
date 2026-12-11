<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/go/actions/workflows/ci.yml"><img src="https://github.com/tasalio/go/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/tasalio/go/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Gravelines, France.

<p align="center">
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/errors.png" width="270" alt="An error with the line that broke" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logs.png" width="270" alt="Logs" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/traces.png" width="270" alt="Traces" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/web-analytics.png" width="270" alt="Web analytics" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

- [JavaScript](https://github.com/tasalio/js): browser, React, Vue, Angular, Node.js, Next.js, Nuxt, SvelteKit, Astro, TanStack Start, React Router, Bun, Deno, Cloudflare Workers
- [React Native and Expo](https://github.com/tasalio/js/tree/main/packages/react-native): iOS, Android and the web
- [PHP](https://github.com/tasalio/php): Laravel, Symfony, plain PHP
- [Python](https://github.com/tasalio/python): Django, FastAPI, Flask, Celery
- [Ruby](https://github.com/tasalio/ruby): Rails, Sidekiq, Sinatra
- [Go](https://github.com/tasalio/go): net/http, Chi, Gin, Echo, Fiber
- [Rust](https://github.com/tasalio/rust): Axum, Actix, tower, tracing
- [Flutter](https://github.com/tasalio/flutter): iOS, Android, web and desktop
- [CLI and bundler plugins](https://github.com/tasalio/cli): Vite, webpack, Rollup, esbuild, Rspack, Turbopack, Metro
- [Coding agents](https://github.com/tasalio/agent): Claude Code, Cursor, Codex

# Official Tasalio SDK for Go
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Go services to [Tasalio](https://tasalio.com). The root module has no dependencies outside the standard library. Each framework adapter is its own module, so you only download the framework you already use.

```bash
go get github.com/tasalio/go
```

**Support policy.** The Go releases still in upstream support, today Go 1.26 and 1.27; every module's `go` line is the older one, and CI tests both on Linux, macOS and Windows. Framework modules support the last two majors where a framework has two (Echo v5 and v4, Fiber v3 and v2), and CI tests each at its oldest supported release and its latest: Gin 1.10, Echo 5.0 and 4.12, Fiber 3.0 and 2.52, zap 1.26, zerolog 1.32, OpenTelemetry 1.30, robfig/cron 3.0.

**Stability.** Before 1.0, a minor release may change the API, and the [changelog](https://github.com/tasalio/go/blob/main/CHANGELOG.md) lists every change under "Breaking". From 1.0, a breaking change only comes with a new major module path (`/v2`). The integration modules share the core's version. `api.txt` holds the public API, and CI fails when it changes by accident.

## Setup

Set `TASALIO_KEY` to the project's secret key (`tsl_sk_…`, it sends logs and traces too), then:

```go
package main

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/tasalio/go" // package tasalio
)

func main() {
	tasalio.Init(tasalio.Options{})       // reads TASALIO_KEY and the other TASALIO_* variables
	defer tasalio.Close(0)                // sends what is queued before the process exits

	mux := http.NewServeMux()             // your routes
	slog.SetDefault(slog.New(tasalio.SlogHandler(slog.NewTextHandler(os.Stderr, nil))))
	http.ListenAndServe(":8080", tasalio.Middleware(mux))
}
```

Go has no process exit hook, so `defer tasalio.Close(0)` in `main` is how queued data leaves on a normal exit. On `SIGTERM` and `SIGINT` the SDK flushes by itself (see Shutdown below).

### net/http, Chi, gorilla/mux

```go
handler := tasalio.Middleware(mux)  // net/http: the route comes from ServeMux's pattern
r := chi.NewRouter(); r.Use(tasalio.Middleware)  // Chi: register it with Use so Chi's route reaches the span
```

### Gin

```go
import tasaliogin "github.com/tasalio/go/gin"

r := gin.Default()
r.Use(tasaliogin.New())
```

### Echo

```go
import tasalioecho "github.com/tasalio/go/echo"   // Echo v5; github.com/tasalio/go/echo4 for Echo v4

e := echo.New()
e.Use(tasalioecho.New())
```

### Fiber

```go
import tasaliofiber "github.com/tasalio/go/fiber"  // Fiber v3; github.com/tasalio/go/fiber2 for Fiber v2

app := fiber.New()
app.Use(tasaliofiber.New())
app.Get("/orders/:id", func(c fiber.Ctx) error { tasalio.SetUser(c.Context(), id); … }) // c.UserContext() in v2
```

Every middleware gives each request a fresh scope from its `traceparent`, `baggage` and the `tsl_did`/`tsl_ses` cookies, so server errors, logs and spans belong to the browser visitor who made the request. It records a SERVER span named `GET /orders/{id}`, reports a panic and passes it on unchanged, and Gin, Echo and Fiber also report a handler's error once it becomes a 5xx. In Echo and Fiber the app's own error handler answers a returned error inside the middleware, as it does inside their own request loggers, so the span and the report carry the status it chose. No adapter reads the request body, and a crawler's request (a `User-Agent` on the shared bot list) makes no span. A panic from a client that went away (`broken pipe`, `connection reset by peer`) is not reported. Stacking two middlewares (`tasalio.Middleware` around a router with its own adapter) still gives one span per request.

### Logs: slog, zap, zerolog

```go
slog.SetDefault(slog.New(tasalio.SlogHandler(existingHandler)))   // nil sends to Tasalio only
logger := zap.New(zapcore.NewTee(core, tasaliozap.Core()))          // github.com/tasalio/go/zap
logger := zerolog.New(zerolog.MultiLevelWriter(os.Stderr, tasaliozerolog.Writer())).Hook(tasaliozerolog.Hook()) // github.com/tasalio/go/zerolog
```

Records at `LogLevel` (default Info) and above are sent, at most `MaxLogsPerSecond` of them (1,000, with a burst of ten times that); the rest are dropped and counted. `LogLevel: tasalio.LevelOff` sends none. An Error record that carries an `error` attribute (`slog.Error("charge failed", "err", err)`) is also sent as an error, once. Use the `…Context` slog methods so a record links to its request. zap takes a context as a field, `zap.Any("ctx", ctx)`. zerolog shows a context only to hooks: give it with `log.Info().Ctx(ctx)` and `tasaliozerolog.Hook()` adds its `trace_id`, `span_id`, `user.id`, `device.id` and `session.id` to the line, which links it. The fields are on the line itself, so every writer of that logger shows them, `os.Stderr` included: drop the hook if your other log sinks must not hold user ids, and rename your own `trace_id` field if you log one.

### OpenTelemetry

If the service already runs OpenTelemetry, add Tasalio to its tracer provider instead of using the built-in tracer:

```go
import tasaliootel "github.com/tasalio/go/otel"

tasaliootel.Register(tracerProvider)
```

Spans get `user.id`, `device.id` and `session.id`, sampled spans are sent to Tasalio, and errors and logs carry OpenTelemetry's trace ids. Put `tasalio.Middleware` outside `otelhttp` so the person is known when the server span starts.

## Use

```go
tasalio.CaptureException(ctx, err)                      // the stack of this call, and every error err wraps
tasalio.CaptureMessage(ctx, "cache rebuilt", tasalio.Call{Level: "warning"})
tasalio.Track(ctx, "order_placed", map[string]any{"total_cents": 1480})
tasalio.Identify(ctx, user.ID, map[string]any{"email": user.Email, "plan": "pro"}, nil)
tasalio.SetTag(ctx, "tier", "starter")                  // errors only
tasalio.Register(ctx, map[string]any{"$account": org})  // events only

err := tasalio.StartSpan(ctx, "load cart", func(ctx context.Context) error { return load(ctx) })

client := &http.Client{Transport: tasalio.RoundTripper(nil)} // CLIENT spans; traceparent to TracePropagationTargets
headers := tasalio.Inject(ctx)                                 // queue these with a job; the worker runs it in
ctx = tasalio.ScopeFromHeaders(context.Background(), headers)  // the same trace, device and session

defer tasalio.Recover(ctx)                              // report a panic, then let it continue
tasalio.Go(ctx, func(ctx context.Context) { work(ctx) }) // a goroutine whose panic is reported first

tasalio.WithHeartbeat(ctx, "nightly-sync", func(ctx context.Context) error { return sync(ctx) })
tasalio.CheckIn(ctx, "nightly-sync", "ok")              // or "start", "fail", an exit code such as "2"
beat := tasalio.StartHeartbeat("queue-worker")          // ok now and every minute; beat.Tick() in the loop, beat.Stop() at the end
```

**Errors.** Go errors carry no stack, so the SDK records the stack where `CaptureException` was called. An error that carries its own (`Callers() []uintptr`, `pkg/errors`' `StackTrace()`, go-errors' `StackFrames()`, pingcap's `GetStackTracer()`) keeps it. The chain from `errors.Unwrap`, `errors.Join` and `Cause()` is sent as the cause list, outermost first, at most five. A panic's stack ends at the line that panicked. Frames from your main module are in-app, with five lines of source either side when the file is readable (production binaries usually ship without their sources, so expect none there). A URL inside a `*url.Error` loses its query and credentials.

**Scope.** Scope lives in `context.Context`. The middleware starts a fresh one per request; `tasalio.EnterScope(ctx)` starts one for a job and `tasalio.ScopeFromRequest(r)` for a request your own code handles. `WithScope(ctx, fn)` forks the current scope. `SetUser(ctx, "")` clears the user but keeps the device; `Reset(ctx)` clears the whole scope, so call it where a request or job signs a person out and goes on working. `tasalio.Go` runs a goroutine in a fork of the scope. `SetTag`, `SetContext` and `Register` given a context without a scope (`context.Background()`) change the process-wide scope every fresh scope starts from. `SetUser`, `AddBreadcrumb` and `Reset` there do nothing (with a debug line), so one request's person never leaks into another's work.

**Several clients.** `tasalio.New(opts)` builds another client; each has its own scope in the context and its own `Middleware`, `RoundTripper`, `SlogHandler` and adapters (`tasaliogin.New(client)`).

**Heartbeats** check in by handle, the name the heartbeat has in Tasalio, with the secret key. Pass a `Monitor` to create or update it from code:

```go
tasalio.WithHeartbeat(ctx, "nightly-sync", syncOrders, tasalio.CheckInOptions{
	Monitor: &tasalio.Monitor{Name: "Nightly sync", Schedule: "0 3 * * *", Timezone: "Europe/Amsterdam", Grace: 10},
})
```

`WithHeartbeat` sends `start`, runs the function as a unit of work, then sends `ok`, or `fail` with the error's type and message; the error is reported once, tagged `heartbeat.handle` and `heartbeat.run_id`, and returned. `CheckIn` takes `start`, `ok`, `fail` or an exit code: `"0"` is ok, `"1"` to `"255"` a failure with that code, anything else a failure without one, so `strconv.Itoa(cmd.ProcessState.ExitCode())` is right even for a process a signal killed. An `os.Exit` inside the function ends the process before anything can be sent; return an error instead. Check-ins are queued and sent in the background in order, each tried three times, so a slow or down ingest never holds up the job and a `start` never lands after its finish; `Flush` and `Close` send them, and at most 100 wait. After a `404` a handle is not checked in again. `StartHeartbeat` is for a worker that never finishes: once `Tick` has been called, a ping goes only when the loop ticked since the last one, so a stuck worker goes silent. Heartbeats are off when `Environment` is `development`, `dev`, `local`, `test` or `testing`, unless `Heartbeats` says otherwise. A handle of 32 lowercase hex characters is a monitor's token and is pinged on its own URL, without the key. A job that panics inside `WithHeartbeat` flushes its `fail` before the panic goes on.

**Scheduled jobs.** With [robfig/cron](https://github.com/robfig/cron), name the jobs that should check in; the schedule rides along as the monitor, and no other job is touched:

```go
import tasaliocron "github.com/tasalio/go/cron"

c := cron.New()
tasaliocron.AddFunc(c, "0 3 * * *", "nightly-sync", func(ctx context.Context) error { return syncOrders(ctx) })
```

A job that runs more often than once a minute still runs, unwatched, with a warning: a minute is the shortest schedule a heartbeat has.

To check in every job instead, add them through `tasaliocron.Wrap(c)` and set `Heartbeats: tasalio.HeartbeatsAll` (or `TASALIO_HEARTBEATS=all`). Each job then checks in by its name: its type's for a `cron.Job`, its function's for a function, in words, so `SyncOrders` is `sync-orders`. A closure has no name and runs unwatched. Like the default, `HeartbeatsAll` sends nothing in development.

```go
w := tasaliocron.Wrap(cron.New())
w.AddFunc("0 3 * * *", SyncOrders) // checks in as sync-orders under HeartbeatsAll
```

**Shutdown.** On `SIGTERM` or `SIGINT` the SDK flushes within `ShutdownTimeoutMs`, then lets the signal do what it did before: by default the process ends as if the SDK were not there (exit status 143 for `SIGTERM`). Go cannot tell whether your program has its own `signal.Notify` for these signals, so a program that shuts down gracefully itself must set `HandleSignals: tasalio.Ptr(false)` (or `TASALIO_HANDLE_SIGNALS=false`) and call `tasalio.Close(0)` at the end of its own shutdown. Otherwise the signal is delivered a second time after the flush, and ends a program that has stopped listening for it.

**Redaction.** Every string the SDK sends passes the shared value patterns first (keys of well-known shapes, bearer tokens, JWTs, credentials in URLs, `password=…`, card numbers, IBANs) and the values of keys on the shared list read `[Filtered]`; both run after your `Before*` hooks and before a long value is cut. `RedactedKeys` adds keys, as words or as a `/pattern/i`. `RedactValues` adds literal strings; the SDK's own key is always one, and so is the value of every environment variable named like a secret unless `RedactEnvValues` is false. Values are read as data: the SDK calls no `String`, `Error` or `MarshalJSON` of your types while it copies them, and a value of such a type is sent as its type name. Give it the string you mean. A captured error's own message is still read, and so is an `error` attribute of an Error log record.

**Serverless.** Call `tasalio.Flush(0)`, or `tasalio.FlushWithContext(ctx)`, before the handler returns. `Flush` and `Close` keep to their timeout and return true when everything queued was accepted; false is telemetry news, never an error to act on.

**Consent.** Backend services keep no visitor storage, so there is nothing to consent to here: the browser SDK decides, and the server follows the device and session it was sent.

**Check the setup.** `TASALIO_KEY=tsl_sk_… go run github.com/tasalio/go/cmd/verify` sends a test error, event, log and span (and a heartbeat to `TASALIO_HEARTBEAT`), prints every answer, and exits 1 when something was refused or not sent (no key, `TASALIO_ENABLED=false`, or a public key for the log and span); its last line says which.

## Options

| Field | Env | Default | |
|---|---|---|---|
| `Key` | `TASALIO_KEY` | none | Secret key `tsl_sk_…`. Without one the client logs one error and sends nothing. A public `tsl_pk_` key sends errors and events only |
| `Host` | `TASALIO_HOST` | `https://in.tasalio.com` | |
| `Enabled` | `TASALIO_ENABLED` | true | false: inert, silent |
| `Debug` | `TASALIO_DEBUG` | false | Logs every drop, hold and response |
| `Release` | `TASALIO_RELEASE` | detected | The hosting platform's variable (`VERCEL_GIT_COMMIT_SHA`, `RENDER_GIT_COMMIT`, …), then CI's (`GITHUB_SHA`, `CI_COMMIT_SHA`, …), then `GIT_COMMIT`, then the build's `vcs.revision`. An empty value or an unexpanded `$NAME` is skipped |
| `Environment` | `TASALIO_ENVIRONMENT` | production | |
| `Service` | `TASALIO_SERVICE` | the executable's name | `service.name` on logs and spans |
| `Errors`, `Events`, `Logs`, `Traces` | | true | `*bool`; turn one product off with `tasalio.Ptr(false)` |
| `ErrorSampleRate`, `EventSampleRate` | | 1 | `*float64`. Events sample per person |
| `TracesSampleRate` | `TASALIO_TRACES_SAMPLE_RATE` | 1 | Follows an incoming `traceparent`'s decision |
| `FlushAt`, `FlushIntervalMs` | | 100, 5000 | |
| `MaxQueueSize` | | 10000 | Records queued. Events, identifies and errors share one queue; logs and spans each have their own and never push the others out |
| `MaxQueueBytes` | | 16 MiB | Bytes queued in all. Past it the oldest span goes first, then the oldest log, then the oldest event, an error last |
| `MaxBatchSize` | | 1000, and 50 errors | Records in one request. Halved after a timeout or a reset, back after an accepted request |
| `RequestTimeoutMs` | | 10000 | One deadline for a whole request: resolving the name, connecting, compressing, the upload and the whole answer |
| `ShutdownTimeoutMs` | | 2000 | The whole budget of `Close`, and of the flush on a signal |
| `HandleSignals` | `TASALIO_HANDLE_SIGNALS` | true | `*bool`. Flush on `SIGTERM` and `SIGINT`, then let the signal act. Set false in a program with its own signal handling. Outside unix no handler is installed |
| `Heartbeats` | `TASALIO_HEARTBEATS` | on; off in development | `HeartbeatsOn`, `HeartbeatsOff` or `HeartbeatsAll` (`true`, `false` or `all`). Off by default when `Environment` is `development`, `dev`, `local`, `test` or `testing`; `HeartbeatsAll` also checks in every job a scheduler integration runs, and is off there too |
| `SendDefaultPii` | | false | true sends every request header, the visitor's address headers included (`X-Forwarded-For`, `X-Real-Ip`, `Forwarded`). A header named like a secret still reads `[Filtered]` |
| `RedactedKeys` | | | Added to the built-in list: words matched as whole words (`user_token`, `X-Api-Key`, `AWSSecretKey`), or a `/pattern/i` matched anywhere in the key |
| `RedactValues` | | | Literal strings of 8 bytes or more, filtered wherever they appear. The SDK's own key always is |
| `RedactEnvValues` | | true | `*bool`. Filters the values of environment variables named like secrets (12 bytes or more, not all digits) |
| `RequestHeaders` | | | Request headers sent with an error besides the seven safe ones. Address headers still need `SendDefaultPii` |
| `SourceContextLines` | | 5 | `*int`. Source lines either side of an in-app frame; 0 sends none |
| `ServerName` | | none | Sent as `host.name`. The machine's host name is never read |
| `MaxErrorsPerMinute` | | 100 | Occurrences of one error sent a minute, whoever met it; the rest are counted |
| `IgnoreErrors` | | | Substrings, or `/patterns/`, of an error's type or message |
| `Tags` | | | Tags every scope starts with; `Reset` keeps them |
| `BeforeSend`, `BeforeTrack`, `BeforeBreadcrumb`, `BeforeSendLog`, `BeforeSendSpan` | | | Get the record as a map; return it, changed or not, or nil to drop it |
| `TracePropagationTargets` | | none | Hosts (or URL prefixes) that get `traceparent` and `baggage` |
| `LogLevel` | `TASALIO_LOG_LEVEL` | Info | A `slog.Leveler`: the lowest level sent as a log (zap and zerolog included). `tasalio.LevelOff` sends none |
| `MaxLogsPerSecond` | `TASALIO_MAX_LOGS_PER_SECOND` | 1000 | `*int`. Past it the newest lines are dropped and counted; 0 turns the valve off |
| `Logger` | | `slog.Default()` | Where the SDK writes its own messages |
| `Transport` | | a clone of `http.DefaultTransport` | The SDK's own connection pool, honouring `HTTPS_PROXY` and `SSL_CERT_FILE`, and never one the app has wrapped for tracing. Redirects are never followed |

Remote settings from `/v1/config` can turn products off or lower sample rates, never raise them.

**Default integrations.** None: Go has no globals to patch. Everything is one of the explicit pieces above, so `Integrations` and `DefaultIntegrations` do not exist in this SDK.

## Overhead

From `go test -bench . -benchmem` on an Apple M-series laptop (Go 1.27, linux/arm64 container), beside the budgets every Tasalio SDK is held to.

| What | Cost | Budget |
|---|---|---|
| `Track` | 2.3 µs, 2.2 KB allocated (15 KB in 0.2.1) | 10 µs, 4 KiB |
| `CaptureException` | 2.3 µs when deduplicated, 12 µs for the first of its kind | 5 µs, 100 µs |
| `Middleware` per request, the SERVER span included | +6 µs and +5.1 KB over a bare handler | 20 µs, 8 KiB |
| `slog` record through `SlogHandler` | 3.2 KB allocated | |
| Tracking and sending 100 events, gzipped into one request | 2.5 µs a record | 5 µs a record for the send |
| The queue at 1,000 records of 1 KiB | 1.2 MiB | 2 MiB |
| Connections opened for 1,000 events in ten flushes | 1 | |

Nothing on the request path waits on the network: records are queued and one background goroutine sends them over one kept-alive connection. CI fails a change that takes an allocation, the queue or the connection count past its budget (`TestBudgets`), and compares every benchmark of a pull request with its base branch: a counter fails at the base plus 10%, a timing at twice the base.

## For coding agents

```md
Tasalio (Go): tasalio.Init(tasalio.Options{}) in main with `defer tasalio.Close(0)`; TASALIO_KEY is the secret key.
Wrap the router: tasalio.Middleware(mux), r.Use(tasalio.Middleware) for Chi, r.Use(tasaliogin.New()) for Gin, e.Use(tasalioecho.New()) for Echo, app.Use(tasaliofiber.New()) for Fiber.
Logs: slog.SetDefault(slog.New(tasalio.SlogHandler(handler))) and use slog.InfoContext(ctx, …).
Pass the request's ctx to every tasalio call. Report goroutine panics with tasalio.Go(ctx, fn) or defer tasalio.Recover(ctx).
Jobs: tasalio.WithHeartbeat(ctx, "nightly-sync", fn) checks in by handle; tasaliocron.AddFunc(c, spec, handle, fn) for robfig/cron.
A program with its own SIGTERM handling sets HandleSignals: tasalio.Ptr(false) and calls tasalio.Close(0) when it shuts down.
```

## Licence

MIT

<!-- tasalio:footer -->
# Resources

- [Documentation](https://tasalio.com/docs)
- [Connect your coding agent](https://tasalio.com/docs/mcp)
- [The wire format](https://tasalio.com/api.md)
- [How every Tasalio SDK behaves](https://github.com/tasalio/spec)
- [Changelog](https://github.com/tasalio/go/blob/main/CHANGELOG.md)
- [Bug tracker](https://github.com/tasalio/go/issues)
<!-- /tasalio:footer -->
