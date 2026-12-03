<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset=".github/readme/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src=".github/readme/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/go/actions/workflows/ci.yml"><img src="https://github.com/tasalio/go/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Helsinki, Finland.

<p align="center">
  <img src=".github/readme/errors.png" width="270" alt="An error with the line that broke" />
  <img src=".github/readme/logs.png" width="270" alt="Logs" />
  <img src=".github/readme/traces.png" width="270" alt="Traces" />
  <img src=".github/readme/web-analytics.png" width="270" alt="Web analytics" />
  <img src=".github/readme/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

<p align="center">
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/javascript.svg" height="40" alt="JavaScript" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/next-js.svg" height="40" alt="Next.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/node-js.svg" height="40" alt="Node.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/tanstack-start.svg" height="40" alt="TanStack Start" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-native.svg" height="40" alt="React Native" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/nuxt.svg" height="40" alt="Nuxt" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/sveltekit.svg" height="40" alt="SvelteKit" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/astro.svg" height="40" alt="Astro" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/angular.svg" height="40" alt="Angular" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-router.svg" height="40" alt="React Router" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/php.svg" height="40" alt="PHP" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/laravel.svg" height="40" alt="Laravel" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/symfony.svg" height="40" alt="Symfony" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/python.svg" height="40" alt="Python" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/django.svg" height="40" alt="Django" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/fastapi.svg" height="40" alt="FastAPI" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/ruby.svg" height="40" alt="Ruby" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/rails.svg" height="40" alt="Rails" /></a>
  <a href="https://github.com/tasalio/go"><img src=".github/readme/sdk-pills/go.svg" height="40" alt="Go" /></a>
  <a href="https://github.com/tasalio/rust"><img src=".github/readme/sdk-pills/rust.svg" height="40" alt="Rust" /></a>
  <a href="https://github.com/tasalio/flutter"><img src=".github/readme/sdk-pills/flutter.svg" height="40" alt="Flutter" /></a>
  <a href="https://github.com/tasalio/cli"><img src=".github/readme/sdk-pills/cli.svg" height="40" alt="CLI" /></a>
  <a href="https://github.com/tasalio/agent"><img src=".github/readme/sdk-pills/coding-agents.svg" height="40" alt="Coding agents" /></a>
</p>

# Official Tasalio SDK for Go
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Go services to [Tasalio](https://tasalio.com). The root module has no dependencies outside the standard library. Each framework adapter is its own module, so you only download the framework you already use.

```bash
go get github.com/tasalio/go
```

**Support policy.** The Go releases still in upstream support, today Go 1.26 and 1.27; every module's `go` line is the older one, and CI tests both on Linux, macOS and Windows. Framework modules support the last two majors where a framework has two (Echo v5 and v4, Fiber v3 and v2), and CI tests each at its oldest supported release and its latest: Gin 1.10, Echo 5.0 and 4.12, Fiber 3.0 and 2.52, zap 1.26, zerolog 1.32, OpenTelemetry 1.30.

**Stability.** Before 1.0, a minor release may change the API, and the changelog lists every change under "Breaking". From 1.0, a breaking change only comes with a new major module path (`/v2`). The integration modules share the core's version. `api.txt` holds the public API, and CI fails when it changes by accident.

## Setup

Set `TASALIO_KEY` to the project's secret key (`tsl_sk_…`, it sends logs and traces too), then:

```go
func main() {
	tasalio.Init(tasalio.Options{})       // reads TASALIO_KEY and the other TASALIO_* variables
	defer tasalio.Close(0)                // sends what is queued before the process exits

	slog.SetDefault(slog.New(tasalio.SlogHandler(slog.NewTextHandler(os.Stderr, nil))))
	http.ListenAndServe(":8080", tasalio.Middleware(mux))
}
```

Go has no process exit hook, so `defer tasalio.Close(0)` in `main` is how queued data leaves on a normal exit. The SDK never installs signal handlers.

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

Every middleware gives each request a fresh scope from its `traceparent`, `baggage` and the `tsl_did`/`tsl_ses` cookies, so server errors, logs and spans belong to the browser visitor who made the request. It records a SERVER span named `GET /orders/{id}`, reports a panic and passes it on unchanged, and Gin, Echo and Fiber also report a handler's error once it becomes a 5xx. A panic from a client that went away (`broken pipe`, `connection reset by peer`) is not reported. Stacking two middlewares (`tasalio.Middleware` around a router with its own adapter) still gives one span per request.

### Logs: slog, zap, zerolog

```go
slog.SetDefault(slog.New(tasalio.SlogHandler(existingHandler)))   // nil sends to Tasalio only
logger := zap.New(zapcore.NewTee(core, tasaliozap.Core()))          // github.com/tasalio/go/zap
logger := zerolog.New(zerolog.MultiLevelWriter(os.Stderr, tasaliozerolog.Writer())) // github.com/tasalio/go/zerolog
```

Records at `LogLevel` (default Info) and above are sent. An Error record that carries an `error` attribute (`slog.Error("charge failed", "err", err)`) is also sent as an error, once. Use the `…Context` slog methods so a record links to its request. zap takes a context as a field, `zap.Any("ctx", ctx)`. zerolog hands writers no context, so its records carry no trace or person.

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

defer tasalio.Recover(ctx)                              // report a panic, then let it continue
tasalio.Go(ctx, func(ctx context.Context) { work(ctx) }) // a goroutine whose panic is reported first

tasalio.WithHeartbeat(ctx, os.Getenv("NIGHTLY_SYNC_TOKEN"), func(ctx context.Context) error { return sync(ctx) })
tasalio.CheckIn(ctx, token, "start", runID)             // or "ok", "fail", an exit code "0" to "255"
```

**Errors.** Go errors carry no stack, so the SDK records the stack where `CaptureException` was called. An error that carries its own (`Callers() []uintptr`, `pkg/errors`' `StackTrace()`, go-errors' `StackFrames()`, pingcap's `GetStackTracer()`) keeps it. The chain from `errors.Unwrap`, `errors.Join` and `Cause()` is sent as the cause list, outermost first, at most five. A panic's stack ends at the line that panicked. Frames from your main module are in-app, with five lines of source either side when the file is readable (production binaries usually ship without their sources, so expect none there). A URL inside a `*url.Error` loses its query and credentials.

**Scope.** Scope lives in `context.Context`. The middleware starts a fresh one per request; `tasalio.EnterScope(ctx)` starts one for a job and `tasalio.ScopeFromRequest(r)` for a request your own code handles. `WithScope(ctx, fn)` forks the current scope. `SetUser(ctx, "")` clears the user but keeps the device; `Reset(ctx)` clears the whole scope, so call it where a request or job signs a person out and goes on working. `tasalio.Go` runs a goroutine in a fork of the scope. `SetTag`, `SetContext` and `Register` given a context without a scope (`context.Background()`) change the process-wide scope every fresh scope starts from. `SetUser`, `AddBreadcrumb` and `Reset` there do nothing (with a debug line), so one request's person never leaks into another's work.

**Several clients.** `tasalio.New(opts)` builds another client; each has its own scope in the context and its own `Middleware`, `RoundTripper`, `SlogHandler` and adapters (`tasaliogin.New(client)`).

**Heartbeats** are queued and sent in the background in order, so a slow or down ingest never holds up the job; `Flush` and `Close` send them. A job that panics inside `WithHeartbeat` flushes its `fail` before the panic goes on.

**Serverless.** Call `tasalio.Flush(0)`, or `tasalio.FlushWithContext(ctx)`, before the handler returns. `Flush` and `Close` keep to their timeout and return true when everything queued was accepted; false is telemetry news, never an error to act on.

**Consent.** Backend services keep no visitor storage, so there is nothing to consent to here: the browser SDK decides, and the server follows the device and session it was sent.

**Check the setup.** `TASALIO_KEY=tsl_sk_… go run github.com/tasalio/go/cmd/verify` sends a test error, event, log and span (and a heartbeat to `TASALIO_HEARTBEAT`), prints every answer, and exits 1 when something was refused.

## Options

| Field | Env | Default | |
|---|---|---|---|
| `Key` | `TASALIO_KEY` | none | Secret key `tsl_sk_…`. Without one the client logs one error and sends nothing. A public `tsl_pk_` key sends errors and events only |
| `Host` | `TASALIO_HOST` | `https://in.tasalio.com` | |
| `Enabled` | `TASALIO_ENABLED` | true | false: inert, silent |
| `Debug` | `TASALIO_DEBUG` | false | Logs every drop, hold and response |
| `Release` | `TASALIO_RELEASE` | detected | Platform variables (`VERCEL_GIT_COMMIT_SHA`, `RENDER_GIT_COMMIT`, `GITHUB_SHA`, …), then the build's `vcs.revision` |
| `Environment` | `TASALIO_ENVIRONMENT` | production | |
| `Service` | `TASALIO_SERVICE` | the executable's name | `service.name` on logs and spans |
| `Errors`, `Events`, `Logs`, `Traces` | | true | `*bool`; turn one product off with `tasalio.Ptr(false)` |
| `ErrorSampleRate`, `EventSampleRate` | | 1 | `*float64`. Events sample per person |
| `TracesSampleRate` | `TASALIO_TRACES_SAMPLE_RATE` | 1 | Follows an incoming `traceparent`'s decision |
| `FlushAt`, `FlushIntervalMs`, `MaxQueueSize` | | 100, 5000, 1000 | |
| `RequestTimeoutMs`, `ShutdownTimeoutMs` | | 10000, 2000 | |
| `SendDefaultPii` | | false | true also sends the visitor's address headers (`X-Forwarded-For`, `X-Real-Ip`, `Forwarded`, `Via`). Cookies and `Authorization` are always left out |
| `RedactedKeys` | | | Added to the built-in list; keys match by whole words (`user_token`, `X-Api-Key`) |
| `IgnoreErrors` | | | Substrings, or `/patterns/`, of an error's type or message |
| `Tags` | | | Tags every scope starts with; `Reset` keeps them |
| `BeforeSend`, `BeforeTrack`, `BeforeBreadcrumb`, `BeforeSendLog`, `BeforeSendSpan` | | | Get the record as a map; return it, changed or not, or nil to drop it |
| `TracePropagationTargets` | | none | Hosts (or URL prefixes) that get `traceparent` and `baggage` |
| `LogLevel` | | Info | The lowest slog level sent as a log (zap and zerolog included) |
| `Logger` | | `slog.Default()` | Where the SDK writes its own messages |
| `Transport` | | a clone of `http.DefaultTransport` | The SDK's own connection pool, honouring `HTTPS_PROXY` and `SSL_CERT_FILE`, and never one the app has wrapped for tracing. Redirects are never followed |

Remote settings from `/v1/config` can turn products off or lower sample rates, never raise them.

**Default integrations.** None: Go has no globals to patch. Everything is one of the explicit pieces above, so `Integrations` and `DefaultIntegrations` do not exist in this SDK.

## Overhead

From `go test -bench .` on an Apple M-series laptop (Go 1.27, linux/arm64 container); CI runs the same benchmarks.

| What | Cost |
|---|---|
| `Middleware` per request | +8 µs and +23 KB allocated over a bare handler (0.5 µs), the SERVER span included |
| `Track` | 5 µs, 15 KB |
| `slog` record through `SlogHandler` | 6.5 µs, 19 KB |
| `CaptureException` | 2 µs when deduplicated; the first of a kind also walks its stack |
| Send path, 100 events gzipped into one request | 0.55 ms |
| Memory at the queue cap (1,000 records of 1 KB in each lane) | 2.7 MB |

Nothing on the request path waits on the network: records are queued and one background goroutine sends them.

## For coding agents

```md
Tasalio (Go): tasalio.Init(tasalio.Options{}) in main with `defer tasalio.Close(0)`; TASALIO_KEY is the secret key.
Wrap the router: tasalio.Middleware(mux), r.Use(tasalio.Middleware) for Chi, r.Use(tasaliogin.New()) for Gin, e.Use(tasalioecho.New()) for Echo, app.Use(tasaliofiber.New()) for Fiber.
Logs: slog.SetDefault(slog.New(tasalio.SlogHandler(handler))) and use slog.InfoContext(ctx, …).
Pass the request's ctx to every tasalio call. Report goroutine panics with tasalio.Go(ctx, fn) or defer tasalio.Recover(ctx).
```

## Licence

MIT

<!-- tasalio:footer -->
# Resources

- [Documentation](https://tasalio.com/docs)
- [Connect your coding agent](https://tasalio.com/docs/mcp)
- [The wire format](https://tasalio.com/api.md)
- [How every Tasalio SDK behaves](https://github.com/tasalio/spec)
- [Bug tracker](https://github.com/tasalio/go/issues)
<!-- /tasalio:footer -->
