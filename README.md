# Tasalio for Go

Errors, events, logs, traces and heartbeats from Go services to [Tasalio](https://tasalio.com). The root module has no dependencies outside the standard library. Each framework adapter is its own module, so you only download the framework you already use.

```bash
go get github.com/tasalio/go
```

Go 1.23 or newer. CI runs the two latest Go releases.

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
import tasalioecho "github.com/tasalio/go/echo"

e := echo.New()
e.Use(tasalioecho.New())
```

Every middleware gives each request a fresh scope from its `traceparent`, `baggage` and the `tsl_did`/`tsl_ses` cookies, so server errors, logs and spans belong to the browser visitor who made the request. It records a SERVER span named `GET /orders/{id}`, reports a panic and passes it on unchanged, and Gin and Echo also report a handler's error once it becomes a 5xx.

### Logs: slog, zap, zerolog

```go
slog.SetDefault(slog.New(tasalio.SlogHandler(existingHandler)))   // nil sends to Tasalio only
logger := zap.New(zapcore.NewTee(core, tasaliozap.Core()))          // github.com/tasalio/go/zap
logger := zerolog.New(zerolog.MultiLevelWriter(os.Stderr, tasaliozerolog.Writer())) // github.com/tasalio/go/zerolog
```

Records at Info and above are sent. An Error record that carries an `error` attribute (`slog.Error("charge failed", "err", err)`) is also sent as an error, once. Use the `…Context` slog methods so a record links to its request. zap takes a context as a field, `zap.Any("ctx", ctx)`. zerolog hands writers no context, so its records carry no trace or person.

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

**Errors.** Go errors carry no stack, so the SDK records the stack where `CaptureException` was called. An error that carries its own (`Callers() []uintptr`, or `pkg/errors`' `StackTrace()`) keeps it. The chain from `errors.Unwrap` and `errors.Join` is sent as the cause list, outermost first, at most five. Frames from your main module are in-app, with five lines of source either side when the file is readable.

**Scope.** Scope lives in `context.Context`. The middleware starts a fresh one per request; `tasalio.EnterScope(ctx)` starts one for a job and `tasalio.ScopeFromRequest(r)` for a request your own code handles. `WithScope(ctx, fn)` forks the current scope. `SetUser(ctx, "")` clears the user but keeps the device; `Reset(ctx)` clears the whole scope. Setters given a context without a scope change the process-wide scope that every fresh scope starts from: its tags, context and registered properties, never its user.

**Several clients.** `tasalio.New(opts)` builds another client; each has its own scope in the context and its own `Middleware`, `RoundTripper`, `SlogHandler` and adapters (`tasaliogin.New(client)`).

**Serverless.** Call `tasalio.Flush(0)` before the handler returns. `Flush` and `Close` return true when everything queued was accepted; false is telemetry news, never an error to act on.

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
| `SendDefaultPii` | | false | |
| `RedactedKeys` | | | Added to the built-in list; keys match by whole words (`user_token`, `X-Api-Key`) |
| `IgnoreErrors` | | | Substrings, or `/patterns/`, of an error's type or message |
| `Tags` | | | Tags every scope starts with; `Reset` keeps them |
| `BeforeSend`, `BeforeTrack`, `BeforeBreadcrumb`, `BeforeSendLog`, `BeforeSendSpan` | | | Get the record as a map; return it, changed or not, or nil to drop it |
| `TracePropagationTargets` | | none | Hosts (or URL prefixes) that get `traceparent` and `baggage` |
| `Logger` | | `slog.Default()` | Where the SDK writes its own messages |
| `Transport` | | `http.DefaultTransport` | Redirects are never followed |

Remote settings from `/v1/config` can turn products off or lower sample rates, never raise them.

**Default integrations.** None: Go has no globals to patch. Everything is one of the explicit pieces above, so `Integrations` and `DefaultIntegrations` do not exist in this SDK.

## For coding agents

```md
Tasalio (Go): tasalio.Init(tasalio.Options{}) in main with `defer tasalio.Close(0)`; TASALIO_KEY is the secret key.
Wrap the router: tasalio.Middleware(mux), r.Use(tasalio.Middleware) for Chi, r.Use(tasaliogin.New()) for Gin, e.Use(tasalioecho.New()) for Echo.
Logs: slog.SetDefault(slog.New(tasalio.SlogHandler(handler))) and use slog.InfoContext(ctx, …).
Pass the request's ctx to every tasalio call. Report goroutine panics with tasalio.Go(ctx, fn) or defer tasalio.Recover(ctx).
```

## Licence

MIT
