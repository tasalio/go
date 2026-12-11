// Package tasalio sends errors, events, logs, traces and heartbeats to Tasalio.
package tasalio

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Version is the SDK version sent as $lib_version.
const Version = "0.4.0"

const (
	lib         = "tasalio-go"
	specVersion = "1.6.0"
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
	MaxQueueSize      int // Records queued. Default 10000
	MaxQueueBytes     int // Bytes queued. Default 16 MiB
	MaxBatchSize      int // Records in one request. Default 1000, and 50 errors
	RequestTimeoutMs  int // One deadline for a whole request. Default 10000
	ShutdownTimeoutMs int // Default 2000

	HandleSignals *bool         // TASALIO_HANDLE_SIGNALS. Flush on SIGTERM and SIGINT, then end as the signal would have. Default true on unix; elsewhere no handler is installed
	Heartbeats    HeartbeatMode // TASALIO_HEARTBEATS (true, false or all). Default on, and off when Environment is development, dev, local, test or testing

	SendDefaultPii     bool
	RedactedKeys       []string          // Added to the built-in list: words, or /patterns/ matched against the whole key
	RedactValues       []string          // Literal strings of 8 bytes or more, filtered wherever they appear
	RedactEnvValues    *bool             // Filter the values of environment variables named like secrets. Default true
	RequestHeaders     []string          // Request headers sent with an error besides the seven safe ones
	SourceContextLines *int              // Source lines sent around each in-app frame. Default 5; 0 sends none
	ServerName         string            // Sent as the host name, which is never read from the machine
	MaxErrorsPerMinute int               // Occurrences of one error sent a minute. Default 100
	IgnoreErrors       []string          // Substrings, or /patterns/, matched against type and message
	Tags               map[string]string // Tags every scope starts with, kept by Reset

	// Hooks get the wire item and return it, changed or not, or nil to drop it.
	BeforeSend, BeforeTrack, BeforeBreadcrumb, BeforeSendLog, BeforeSendSpan func(map[string]any) map[string]any

	TracePropagationTargets []string // Hosts that get traceparent and baggage on outgoing requests

	LogLevel         slog.Leveler // TASALIO_LOG_LEVEL. The lowest level sent as a log. Default Info; LevelOff sends none
	MaxLogsPerSecond *int         // TASALIO_MAX_LOGS_PER_SECOND. Default 1000; 0 turns the valve off

	Logger    *slog.Logger      // Where the SDK writes its own messages. Default slog.Default()
	Transport http.RoundTripper // Default a clone of http.DefaultTransport
}

// LevelOff as Options.LogLevel sends no log records.
const LevelOff = slog.Level(math.MaxInt32)

// Ptr returns a pointer to v, for the pointer fields of Options.
func Ptr[T any](v T) *T { return &v }

var (
	defaultMu     sync.Mutex
	defaultClient atomic.Pointer[Client]
	beforeInit    = &Client{inert: true, closed: make(chan struct{}), base: &scope{}}
	warnedEarly   atomic.Bool
)

// Init builds the default client the package-level functions use. A second Init
// warns and returns the first client, unless that one was closed.
func Init(o Options) *Client {
	defaultMu.Lock()
	defer defaultMu.Unlock()
	if c := defaultClient.Load(); c != nil && !c.closing.Load() {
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

// HeartbeatMode is Options.Heartbeats.
type HeartbeatMode int

const (
	HeartbeatsDefault HeartbeatMode = iota // TASALIO_HEARTBEATS, else on except in development and test
	HeartbeatsOn                           // On, in development and test too
	HeartbeatsOff                          // No check-in at all
	// HeartbeatsAll checks in every job a scheduler integration runs, by its name, besides the ones given a
	// handle. Like the default it is off in development and test.
	HeartbeatsAll
)

func envHeartbeats() HeartbeatMode {
	if strings.EqualFold(env("TASALIO_HEARTBEATS"), "all") {
		return HeartbeatsAll
	}
	if b := envBool("TASALIO_HEARTBEATS"); b != nil {
		return map[bool]HeartbeatMode{true: HeartbeatsOn, false: HeartbeatsOff}[*b]
	}
	return HeartbeatsDefault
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

// releaseNames are read in this order (spec section 23): the app's own, the hosting platforms, CI, the generic names.
var releaseNames = []string{"TASALIO_RELEASE",
	"VERCEL_GIT_COMMIT_SHA", "CF_PAGES_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA", "HEROKU_SLUG_COMMIT", "HEROKU_BUILD_COMMIT", "SOURCE_VERSION", "KAMAL_VERSION",
	"GITHUB_SHA", "CI_MERGE_REQUEST_SOURCE_BRANCH_SHA", "CI_COMMIT_SHA", "BITBUCKET_COMMIT", "CIRCLE_SHA1", "BUILD_SOURCEVERSION", "CODEBUILD_RESOLVED_SOURCE_VERSION",
	"AWS_COMMIT_ID", "BUILDKITE_COMMIT", "DRONE_COMMIT_SHA", "SEMAPHORE_GIT_SHA", "CIRRUS_CHANGE_IN_REPO", "CM_COMMIT", "GIT_CLONE_COMMIT_HASH", "TRAVIS_PULL_REQUEST_SHA", "COMMIT_REF",
	"GIT_COMMIT", "BUILD_VCS_NUMBER"}

var unexpanded = regexp.MustCompile(`^\$(\w+|\{\w+\})$`)

// detectRelease skips an empty value and a template nobody expanded: $NAME, ${NAME} or the variable's own name.
func detectRelease(getenv func(string) string) string {
	for _, name := range releaseNames {
		if name == "GITHUB_SHA" {
			if v := pullRequestHead(getenv); v != "" {
				return v
			}
		}
		v := strings.TrimSpace(getenv(name))
		if v == "" || v == name || unexpanded.MatchString(v) {
			continue
		}
		return v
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
func pullRequestHead(getenv func(string) string) string {
	if !strings.HasPrefix(getenv("GITHUB_EVENT_NAME"), "pull_request") {
		return ""
	}
	b, err := os.ReadFile(getenv("GITHUB_EVENT_PATH"))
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
func ScopeFromHeaders(ctx context.Context, headers map[string]string) context.Context {
	return Default().ScopeFromHeaders(ctx, headers)
}
func Inject(ctx context.Context) map[string]string { return Default().Inject(ctx) }
func CheckIn(ctx context.Context, handle, status string, opts ...CheckInOptions) {
	Default().CheckIn(ctx, handle, status, opts...)
}
func WithHeartbeat(ctx context.Context, handle string, fn func(context.Context) error, opts ...CheckInOptions) error {
	return Default().WithHeartbeat(ctx, handle, fn, opts...)
}
func StartHeartbeat(handle string, opts ...CheckInOptions) *Heartbeat {
	return Default().StartHeartbeat(handle, opts...)
}
func StartSpan(ctx context.Context, name string, fn func(context.Context) error, call ...Call) error {
	return Default().StartSpan(ctx, name, fn, call...)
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
