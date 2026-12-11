package tasalio

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// Client sends to one Tasalio project. Build it with New or Init; every method is
// safe on any input and never panics into the caller.
type Client struct {
	o                             Options
	inert                         bool
	host, key                     string
	release, environment, service string
	flushAt                       int
	interval, timeout, shutdown   time.Duration
	redact                        [][]string
	redactRe                      []*regexp.Regexp
	literals, headers             []string
	contextLines, maxErrors       int
	minLog                        slog.Leveler
	logRate                       int
	ignore                        []*regexp.Regexp
	ignoreText                    []string
	logger                        *slog.Logger
	rt                            http.RoundTripper
	base                          *scope
	set                           atomic.Pointer[settings]
	local                         settings
	configLoaded                  chan struct{}
	configOnce                    sync.Once
	configAt                      time.Time
	external                      atomic.Pointer[func(context.Context) (string, string, bool, bool)]

	q         *sender
	wake      chan struct{}
	bg, live  context.Context // background flushes and config end when Close starts, pings when it ends
	stopBg    context.CancelFunc
	stopLive  context.CancelFunc
	beats     bool
	everyJob  bool
	checkIns  chan ping
	pinging   int
	pinged    chan struct{}
	gone      map[string]bool // handles the server does not know: never checked in again
	workers   map[string]*Heartbeat
	said      map[string]bool
	closing   atomic.Bool
	closed    chan struct{}
	closeOnce sync.Once
	closeOK   bool
	signals   bool
	closeDone chan struct{}

	mu     sync.Mutex
	logged map[string]time.Time
	seen   map[string]time.Time
	shapes map[string]*errorShape
	traces map[string]int

	keyMu   sync.RWMutex
	keySeen map[string]bool

	valve     sync.Mutex
	logAt     time.Time
	logTokens float64
}

type settings struct {
	enabled                         bool
	errors, events, logs, traces    bool
	errorRate, eventRate, traceRate float64
}

// New builds a client. It never fails: without a key it logs one error and sends nothing.
func New(o Options) (c *Client) {
	c = &Client{o: o, closed: make(chan struct{}), closeDone: make(chan struct{}), base: &scope{}, configLoaded: make(chan struct{}),
		logged: map[string]time.Time{}, seen: map[string]time.Time{}, shapes: map[string]*errorShape{}, gone: map[string]bool{}, workers: map[string]*Heartbeat{}, said: map[string]bool{}, traces: map[string]int{}, wake: make(chan struct{}, 1)}
	c.logger = o.Logger
	began := time.Now()
	defer func() {
		if c.q != nil {
			c.q.initMs = float64(time.Since(began).Microseconds()) / 1000
		}
	}()
	defer func() {
		if p := recover(); p != nil {
			c.inert = true
			c.error("init", fmt.Sprintf("could not start (%v); nothing will be sent", p))
		}
	}()
	enabled := o.Enabled
	if enabled == nil {
		enabled = envBool("TASALIO_ENABLED")
	}
	if !on(enabled) {
		c.inert = true
		return c
	}
	c.key = pick(strings.TrimSpace(o.Key), env("TASALIO_KEY"))
	if c.key == "" {
		c.inert = true
		c.error("key", "no key: set TASALIO_KEY or Options.Key to the project's secret key (tsl_sk_…); nothing will be sent")
		return c
	}
	if v := envBool("TASALIO_DEBUG"); v != nil && !o.Debug {
		c.o.Debug = *v
	}
	c.host = strings.TrimRight(pick(pick(o.Host, env("TASALIO_HOST")), "https://in.tasalio.com"), "/")
	c.release = pick(o.Release, detectRelease(os.Getenv))
	c.environment = pick(pick(o.Environment, env("TASALIO_ENVIRONMENT")), "production")
	c.service = pick(pick(o.Service, env("TASALIO_SERVICE")), serviceName())
	c.flushAt = o.FlushAt
	if c.flushAt <= 0 {
		c.flushAt = 100
	}
	c.interval = c.ms(o.FlushIntervalMs, 5000)
	c.timeout = c.ms(o.RequestTimeoutMs, 10000)
	c.shutdown = c.ms(o.ShutdownTimeoutMs, 2000)
	for _, k := range o.RedactedKeys {
		if w, re := keyRule(k); re != nil {
			c.redactRe = append(c.redactRe, re)
		} else if len(w) > 0 {
			c.redact = append(c.redact, w)
		}
	}
	c.setLiterals(on(o.RedactEnvValues))
	for _, h := range o.RequestHeaders {
		c.headers = append(c.headers, strings.ToLower(strings.TrimSpace(h)))
	}
	c.contextLines = 5
	if o.SourceContextLines != nil {
		c.contextLines = min(max(*o.SourceContextLines, 0), 50)
	}
	c.maxErrors = o.MaxErrorsPerMinute
	if c.maxErrors <= 0 {
		c.maxErrors = 100
	}
	if c.minLog = o.LogLevel; c.minLog == nil {
		c.minLog = envLevel("TASALIO_LOG_LEVEL")
	}
	c.logRate = 1000
	if o.MaxLogsPerSecond != nil {
		c.logRate = *o.MaxLogsPerSecond
	} else if n, err := strconv.Atoi(env("TASALIO_MAX_LOGS_PER_SECOND")); err == nil && n >= 0 {
		c.logRate = n
	}
	for _, s := range o.IgnoreErrors {
		if len(s) > 2 && s[0] == '/' && s[len(s)-1] == '/' {
			if re, err := regexp.Compile(s[1 : len(s)-1]); err == nil {
				c.ignore = append(c.ignore, re)
				continue
			}
		}
		if s != "" {
			c.ignoreText = append(c.ignoreText, s)
		}
	}
	c.rt = o.Transport
	if c.rt == nil {
		c.rt = ownTransport()
	}
	traceRate := o.TracesSampleRate
	if traceRate == nil {
		if v, err := parseFloat(env("TASALIO_TRACES_SAMPLE_RATE")); err == nil {
			traceRate = &v
		}
	}
	c.local = settings{enabled: true, errors: on(o.Errors), events: on(o.Events), logs: on(o.Logs), traces: on(o.Traces),
		errorRate: c.rate(o.ErrorSampleRate, "ErrorSampleRate"), eventRate: c.rate(o.EventSampleRate, "EventSampleRate"), traceRate: c.rate(traceRate, "TracesSampleRate")}
	if strings.HasPrefix(c.key, "tsl_pk_") && (c.local.logs || c.local.traces) {
		c.warn("key", "logs and traces need the project's secret key (tsl_sk_…); they stay off with the public key")
		c.local.logs, c.local.traces = false, false
	}
	s := c.local
	c.set.Store(&s)
	for k, v := range o.Tags {
		c.base.setTag(k, v)
	}
	c.q = newSender(c)
	c.bg, c.stopBg = context.WithCancel(context.Background())
	c.live, c.stopLive = context.WithCancel(context.Background())
	c.checkIns = make(chan ping, 100)
	mode := pick(o.Heartbeats, envHeartbeats())
	c.everyJob = mode == HeartbeatsAll
	c.beats = mode == HeartbeatsOn || mode != HeartbeatsOff && !slices.Contains([]string{"development", "dev", "local", "test", "testing"}, strings.ToLower(c.environment))
	go c.loop()
	go c.pings()
	go c.loadConfig()
	if on(pick(o.HandleSignals, envBool("TASALIO_HANDLE_SIGNALS"))) {
		c.signals = true
		watchSignals(c)
	}
	return c
}

// ownTransport keeps the SDK out of the app's connection pool and off a DefaultTransport the
// app has wrapped, so ingest requests never become spans of their own.
func ownTransport() http.RoundTripper {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		return t.Clone()
	}
	return &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, MaxIdleConns: 10, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second}
}

// words splits a key into lowercase words at _ - . spaces and camelCase: userToken is user token.
func words(key string) []string {
	var out []string
	var cur []rune
	rs := []rune(key)
	flush := func() {
		if len(cur) > 0 {
			out = append(out, strings.ToLower(string(cur)))
			cur = nil
		}
	}
	for i, r := range rs {
		switch {
		case r == '_' || r == '-' || r == '.' || unicode.IsSpace(r):
			flush()
			continue
		case unicode.IsUpper(r) && i > 0 && (unicode.IsLower(rs[i-1]) || unicode.IsDigit(rs[i-1]) || unicode.IsUpper(rs[i-1]) && i+1 < len(rs) && unicode.IsLower(rs[i+1])):
			flush()
		}
		cur = append(cur, r)
	}
	flush()
	return out
}

func (c *Client) now() *settings {
	if c.inert || c.closing.Load() {
		return nil
	}
	if s := c.set.Load(); s != nil && s.enabled {
		return s
	}
	return nil
}

// guard keeps an SDK failure inside the SDK.
func (c *Client) guard(where string) {
	if p := recover(); p != nil {
		c.warn("panic:"+where, fmt.Sprintf("%s failed inside the SDK: %v", where, p))
	}
}

type internalKey struct{}

var internal = context.WithValue(context.Background(), internalKey{}, true)

func isInternal(ctx context.Context) bool { return ctx != nil && ctx.Value(internalKey{}) != nil }

// say writes the SDK's own line once per cause per minute; debug lines are written only with Debug.
func (c *Client) say(level slog.Level, cause, msg string) {
	if c == nil || level < slog.LevelWarn && !c.o.Debug {
		return
	}
	c.mu.Lock()
	if c.logged == nil {
		c.logged = map[string]time.Time{}
	}
	last, ok := c.logged[cause]
	if ok && time.Since(last) < time.Minute {
		c.mu.Unlock()
		return
	}
	if len(c.logged) >= 1000 {
		maps.DeleteFunc(c.logged, func(_ string, at time.Time) bool { return time.Since(at) >= time.Minute })
		if len(c.logged) >= 1000 {
			clear(c.logged)
		}
	}
	c.logged[cause] = time.Now()
	c.mu.Unlock()
	defer func() { _ = recover() }()
	logger := c.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Log(internal, level, "tasalio: "+msg)
}

// first is true once per cause, for what is said once in the life of the client.
func (c *Client) first(cause string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.said[cause] || len(c.said) >= 1000 {
		return false
	}
	c.said[cause] = true
	return true
}

func (c *Client) debug(msg string)        { c.say(slog.LevelDebug, msg, msg) }
func (c *Client) warn(cause, msg string)  { c.say(slog.LevelWarn, cause, msg) }
func (c *Client) error(cause, msg string) { c.say(slog.LevelError, cause, msg) }

// Flush sends what is queued, heartbeat pings included, and waits up to timeout
// (0: RequestTimeoutMs). It returns true when everything queued at the call was accepted.
func (c *Client) Flush(timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = c.timeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.FlushWithContext(ctx)
}

// FlushWithContext is Flush bounded by ctx instead of a timeout.
func (c *Client) FlushWithContext(ctx context.Context) bool {
	if c.inert {
		return true
	}
	defer c.guard("Flush")
	return c.flush(ctxOr(ctx))
}

func (c *Client) flush(ctx context.Context) bool {
	ok := c.q.flush(ctx, true)
	select {
	case <-c.pingsSent():
		return ok
	case <-ctx.Done():
		return false
	}
}

// Close flushes within timeout (0: ShutdownTimeoutMs) and stops for good. Every call
// returns the first call's outcome.
func (c *Client) Close(timeout time.Duration) bool {
	if c.inert {
		return true
	}
	c.closeOnce.Do(func() {
		defer close(c.closeDone)
		defer c.guard("Close")
		c.closing.Store(true)
		if c.signals {
			unwatchSignals(c)
		}
		c.stopBg()
		if timeout <= 0 {
			timeout = c.shutdown
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		c.closeOK = c.flush(ctx)
		c.q.abandon()
		c.stopLive()
		close(c.closed)
		if t, ok := c.rt.(interface{ CloseIdleConnections() }); ok && c.o.Transport == nil {
			t.CloseIdleConnections()
		}
	})
	<-c.closeDone
	return c.closeOK
}

func (c *Client) loop() {
	tick := time.NewTicker(c.interval)
	defer tick.Stop()
	for {
		select {
		case <-c.closed:
			return
		case <-tick.C:
			c.q.background(true)
		case <-c.wake:
			c.q.background(false)
		}
	}
}

func (c *Client) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Go runs fn in a goroutine, in a fork of ctx's scope, and reports a panic in it before the process dies.
func (c *Client) Go(ctx context.Context, fn func(context.Context)) {
	if fn == nil {
		c.warn("go", "Go was given no function")
		return
	}
	ctx = ctxOr(ctx)
	if s := c.scope(ctx); s != c.base {
		ctx = context.WithValue(ctx, scopeKey{c}, s.copy(true))
	}
	go func() {
		defer func() {
			if p := recover(); p != nil {
				c.crashed(ctx, p)
			}
		}()
		fn(ctx)
	}()
}

// Recover reports a panic and panics on with the same value. Defer it directly.
func (c *Client) Recover(ctx context.Context) {
	if p := recover(); p != nil {
		c.crashed(ctx, p)
	}
}

func (c *Client) crashed(ctx context.Context, p any) {
	func() {
		defer c.guard("Recover")
		c.capturePanic(ctx, p, nil)
		c.Flush(c.shutdown)
	}()
	panic(p)
}

func parseFloat(s string) (float64, error) {
	var f float64
	_, err := fmt.Sscan(s, &f)
	if err == nil && (math.IsNaN(f) || f < 0 || f > 1) {
		err = fmt.Errorf("out of range")
	}
	return f, err
}
