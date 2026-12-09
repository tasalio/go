// Package tasalio sends errors, events, logs, traces and heartbeats to Tasalio.
package tasalio

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Version is the SDK version sent as $lib_version.
const Version = "0.2.0"

const (
	lib         = "tasalio-go"
	specVersion = "1.4.0"
	userAgent   = lib + "/" + Version
)

// Options configure a Client. Fields left zero take their default; pointer fields
// exist where the default is not the zero value. Use Ptr to set them.
type Options struct {
	Key         string // TASALIO_KEY. The project's secret key, tsl_sk_…
	Host        string // TASALIO_HOST. Default https://in.tasalio.com
	Enabled     *bool  // TASALIO_ENABLED. Default true
	Debug       bool   // TASALIO_DEBUG
	Release     string // TASALIO_RELEASE. Detected when unset
	Environment string // TASALIO_ENVIRONMENT. Default production
	Service     string // TASALIO_SERVICE. Default the executable's name

	Errors, Events, Logs, Traces *bool // Default true

	ErrorSampleRate  *float64 // Default 1, random per occurrence
	EventSampleRate  *float64 // Default 1, deterministic per person
	TracesSampleRate *float64 // TASALIO_TRACES_SAMPLE_RATE. Default 1

	FlushAt           int // Default 100
	FlushIntervalMs   int // Default 5000
	MaxQueueSize      int // Default 1000
	RequestTimeoutMs  int // Default 10000
	ShutdownTimeoutMs int // Default 2000

	SendDefaultPii bool
	RedactedKeys   []string          // Added to the built-in list
	IgnoreErrors   []string          // Substrings, or /patterns/, matched against type and message
	Tags           map[string]string // Tags every scope starts with, kept by Reset

	// Hooks get the wire item and return it, changed or not, or nil to drop it.
	BeforeSend, BeforeTrack, BeforeBreadcrumb, BeforeSendLog, BeforeSendSpan func(map[string]any) map[string]any

	TracePropagationTargets []string // Hosts that get traceparent and baggage on outgoing requests

	LogLevel  slog.Level        // The lowest slog level sent as a log. Default Info
	Logger    *slog.Logger      // Where the SDK writes its own messages. Default slog.Default()
	Transport http.RoundTripper // Default a clone of http.DefaultTransport
}

// Ptr returns a pointer to v, for the pointer fields of Options.
func Ptr[T any](v T) *T { return &v }

var (
	defaultMu     sync.Mutex
	defaultClient atomic.Pointer[Client]
	beforeInit    = &Client{inert: true, closed: make(chan struct{}), base: &scope{}}
	warnedEarly   atomic.Bool
)

// Init builds the default client the package-level functions use. A second Init
// warns and returns the first client.
func Init(o Options) *Client {
	defaultMu.Lock()
	defer defaultMu.Unlock()
	if c := defaultClient.Load(); c != nil {
		c.warn("init", "Init was called twice; the first client is kept")
		return c
	}
	c := New(o)
	defaultClient.Store(c)
	return c
}

// Default is the client Init built. Before Init it is an inert client that warns once.
func Default() *Client {
	if c := defaultClient.Load(); c != nil {
		return c
	}
	if !warnedEarly.Swap(true) {
		slog.Warn("tasalio: called before Init; nothing is sent")
	}
	return beforeInit
}

func env(name string) string { return strings.TrimSpace(os.Getenv(name)) }

func envBool(name string) *bool {
	if v, err := strconv.ParseBool(env(name)); err == nil {
		return &v
	}
	return nil
}

func pick[T comparable](code, fallback T) T {
	var zero T
	if code != zero {
		return code
	}
	return fallback
}

func on(v *bool) bool { return v == nil || *v }

func (c *Client) rate(v *float64, name string) float64 {
	if v == nil {
		return 1
	}
	if *v < 0 || *v > 1 || *v != *v {
		c.warn("option:"+name, name+" must be between 0 and 1; using 1")
		return 1
	}
	return *v
}

func (c *Client) ms(v int, def int) time.Duration {
	if v <= 0 {
		v = def
	}
	return time.Duration(v) * time.Millisecond
}

func detectRelease() string {
	for _, name := range []string{"TASALIO_RELEASE", "VERCEL_GIT_COMMIT_SHA", "CF_PAGES_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA",
		"HEROKU_BUILD_COMMIT", "HEROKU_SLUG_COMMIT", "SOURCE_VERSION", "CODEBUILD_RESOLVED_SOURCE_VERSION", "COMMIT_REF", "GITHUB_SHA", "CI_COMMIT_SHA"} {
		if name == "GITHUB_SHA" {
			if v := pullRequestHead(); v != "" {
				return v
			}
		}
		if v := env(name); v != "" {
			return v
		}
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
	}
	return ""
}

// pullRequestHead is the head commit of a GitHub Actions pull request run, whose GITHUB_SHA is a merge commit.
func pullRequestHead() string {
	if !strings.HasPrefix(env("GITHUB_EVENT_NAME"), "pull_request") {
		return ""
	}
	b, err := os.ReadFile(env("GITHUB_EVENT_PATH"))
	if err != nil {
		return ""
	}
	var ev struct {
		PullRequest struct{ Head struct{ Sha string } } `json:"pull_request"`
	}
	_ = json.Unmarshal(b, &ev)
	return ev.PullRequest.Head.Sha
}

// The package-level functions use the default client.

func CaptureException(ctx context.Context, err error, call ...Call) string {
	return Default().CaptureException(ctx, err, call...)
}
func CaptureMessage(ctx context.Context, msg string, call ...Call) string {
	return Default().CaptureMessage(ctx, msg, call...)
}
func Track(ctx context.Context, name string, props map[string]any, call ...Call) {
	Default().Track(ctx, name, props, call...)
}
func Identify(ctx context.Context, userID string, set, setOnce map[string]any, call ...Call) {
	Default().Identify(ctx, userID, set, setOnce, call...)
}
func SetTraits(ctx context.Context, set, setOnce map[string]any) {
	Default().SetTraits(ctx, set, setOnce)
}
func UnsetTraits(ctx context.Context, keys ...string)        { Default().UnsetTraits(ctx, keys...) }
func SetUser(ctx context.Context, userID string)             { Default().SetUser(ctx, userID) }
func Reset(ctx context.Context)                              { Default().Reset(ctx) }
func SetTag(ctx context.Context, key, value string)          { Default().SetTag(ctx, key, value) }
func SetTags(ctx context.Context, tags map[string]string)    { Default().SetTags(ctx, tags) }
func SetContext(ctx context.Context, name string, value any) { Default().SetContext(ctx, name, value) }
func Register(ctx context.Context, props map[string]any)     { Default().Register(ctx, props) }
func Unregister(ctx context.Context, key string)             { Default().Unregister(ctx, key) }
func AddBreadcrumb(ctx context.Context, b Breadcrumb)        { Default().AddBreadcrumb(ctx, b) }
func WithScope(ctx context.Context, fn func(context.Context) error) error {
	return Default().WithScope(ctx, fn)
}
func EnterScope(ctx context.Context) context.Context   { return Default().EnterScope(ctx) }
func ScopeFromRequest(r *http.Request) context.Context { return Default().ScopeFromRequest(r) }
func CheckIn(ctx context.Context, token, status, runID string) {
	Default().CheckIn(ctx, token, status, runID)
}
func WithHeartbeat(ctx context.Context, token string, fn func(context.Context) error) error {
	return Default().WithHeartbeat(ctx, token, fn)
}
func StartSpan(ctx context.Context, name string, fn func(context.Context) error) error {
	return Default().StartSpan(ctx, name, fn)
}
func Middleware(next http.Handler) http.Handler { return &handler{next: next} }
func RoundTripper(base http.RoundTripper) http.RoundTripper {
	return &roundTripper{base: base}
}
func SlogHandler(next slog.Handler) slog.Handler       { return &slogHandler{next: next} }
func Go(ctx context.Context, fn func(context.Context)) { Default().Go(ctx, fn) }
func Flush(timeout time.Duration) bool                 { return Default().Flush(timeout) }
func FlushWithContext(ctx context.Context) bool        { return Default().FlushWithContext(ctx) }
func Close(timeout time.Duration) bool                 { return Default().Close(timeout) }

// Recover reports a panic and panics on with the same value. Defer it directly:
// defer tasalio.Recover(ctx).
func Recover(ctx context.Context) {
	if p := recover(); p != nil {
		Default().crashed(ctx, p)
	}
}

func serviceName() string {
	if len(os.Args) > 0 {
		return strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe")
	}
	return "go"
}
