package tasalio

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tasalio/go/internal/selftest"
)

// Span kinds, as OTLP numbers them.
const (
	KindInternal = 1
	KindServer   = 2
	KindClient   = 3
	KindConsumer = 5
)

type span struct {
	c                         *Client
	traceID, spanID, parentID string
	name                      string
	kind                      int
	start                     time.Time
	attrs                     map[string]any
	failed                    bool
	recording, root           bool
}

// traceOf is the trace and span an error or log made in ctx belongs to.
func (c *Client) traceOf(ctx context.Context) (trace, spanID string, sampled bool) {
	if ctx == nil {
		return "", "", false
	}
	if fn := c.external.Load(); fn != nil {
		if t, s, ok := (*fn)(ctx); ok {
			return t, s, false
		}
	}
	if sp, ok := ctx.Value(spanKey{c}).(*span); ok {
		return sp.traceID, sp.spanID, sp.recording
	}
	s := c.scope(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traceID, s.rootID, s.sampled
}

func (c *Client) newSpan(ctx context.Context, name string, kind int) *span {
	sp := &span{c: c, spanID: newID(8), name: name, kind: kind, start: time.Now(), attrs: map[string]any{}}
	if parent, ok := ctx.Value(spanKey{c}).(*span); ok {
		sp.traceID, sp.parentID, sp.recording = parent.traceID, parent.spanID, parent.recording
	} else if s := c.scope(ctx); s != c.base {
		s.mu.Lock()
		sp.traceID, sp.parentID, sp.recording, sp.root = s.traceID, s.parentID, s.sampled, true
		s.mu.Unlock()
	} else {
		set := c.now()
		sp.traceID, sp.root = newID(16), true
		sp.recording = set != nil && set.traces && c.external.Load() == nil && (selftest.Is(ctx) || fnv(sp.traceID) < set.traceRate)
	}
	c.admit(sp)
	return sp
}

// admit keeps at most 1000 spans per trace in this process.
func (c *Client) admit(sp *span) {
	if !sp.recording {
		return
	}
	c.mu.Lock()
	c.traces[sp.traceID]++
	over := c.traces[sp.traceID] > 1000
	c.mu.Unlock()
	if over {
		sp.recording = false
		c.q.count("queue_overflow", "span", 1)
	}
}

func (sp *span) end() {
	c := sp.c
	if sp.root {
		c.mu.Lock()
		delete(c.traces, sp.traceID)
		c.mu.Unlock()
	}
	if set := c.now(); !sp.recording || set == nil || !set.traces {
		return
	}
	attrs := maps.Clone(sp.attrs)
	item := map[string]any{"traceId": sp.traceID, "spanId": sp.spanID, "name": clip(sp.name, 512), "kind": sp.kind,
		"startTimeUnixNano": strconv.FormatInt(sp.start.UnixNano(), 10), "endTimeUnixNano": strconv.FormatInt(time.Now().UnixNano(), 10),
		"attributes": attrs, "status": map[string]any{"code": 0}}
	if sp.parentID != "" {
		item["parentSpanId"] = sp.parentID
	}
	if sp.failed {
		item["status"] = map[string]any{"code": 2}
	}
	c.queueSpan(item)
}

func (c *Client) queueSpan(item map[string]any) {
	if item = c.hook(c.o.BeforeSendSpan, item, "BeforeSendSpan"); item == nil {
		c.q.count("before_send", "span", 1)
		return
	}
	attrs, _ := item["attributes"].(map[string]any)
	item["attributes"] = otlpAttrs(attrs)
	c.q.add("span", item)
}

// SpanData is a finished span from another tracer. The otel module sends OpenTelemetry spans with it.
type SpanData struct {
	TraceID, SpanID, ParentSpanID, Name string
	Kind                                int
	Failed                              bool
	Start, End                          time.Time
	Attributes                          map[string]any
}

// SendSpan queues a span made by another tracer.
func (c *Client) SendSpan(d SpanData) {
	if set := c.now(); set == nil || !set.traces {
		return
	}
	defer c.guard("SendSpan")
	item := map[string]any{"traceId": d.TraceID, "spanId": d.SpanID, "name": clip(d.Name, 512), "kind": d.Kind,
		"startTimeUnixNano": strconv.FormatInt(d.Start.UnixNano(), 10), "endTimeUnixNano": strconv.FormatInt(d.End.UnixNano(), 10),
		"attributes": c.cleanMap(d.Attributes), "status": map[string]any{"code": 0}}
	// The span's identity is what links it to a person; "session" in session.id would filter it.
	for _, k := range []string{"user.id", "session.id", "device.id"} {
		if v, ok := d.Attributes[k]; ok {
			item["attributes"].(map[string]any)[k] = c.clean(v, 2)
		}
	}
	put(item, "parentSpanId", d.ParentSpanID)
	if d.Failed {
		item["status"] = map[string]any{"code": 2}
	}
	c.queueSpan(item)
}

// UseTraceContext makes errors and logs take their trace from fn, such as an OpenTelemetry span
// in ctx, and stops the built-in tracer from sending spans. The otel module calls it.
func (c *Client) UseTraceContext(fn func(context.Context) (traceID, spanID string, ok bool)) {
	if fn != nil {
		c.external.Store(&fn)
	}
}

// Identity is the user, device and session of the scope in ctx.
func (c *Client) Identity(ctx context.Context) (userID, deviceID, sessionID string) {
	s := c.scope(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.user, s.device, s.session
}

func (c *Client) identityAttrs(ctx context.Context, attrs map[string]any) {
	u, d, s := c.Identity(ctx)
	put(attrs, "user.id", u)
	put(attrs, "device.id", d)
	put(attrs, "session.id", s)
}

// StartSpan runs fn in a span named name, under the request or span in ctx, and returns fn's error.
func (c *Client) StartSpan(ctx context.Context, name string, fn func(context.Context) error) (err error) {
	if fn == nil {
		c.warn("span-fn", "StartSpan was given no function")
		return nil
	}
	ctx = ctxOr(ctx)
	var sp *span
	if !c.inert {
		func() {
			defer c.guard("StartSpan")
			sp = c.newSpan(ctx, name, KindInternal)
		}()
	}
	if sp == nil {
		return fn(ctx)
	}
	defer func() {
		p := recover()
		func() {
			defer c.guard("StartSpan")
			sp.failed = p != nil || err != nil
			c.identityAttrs(ctx, sp.attrs)
			sp.end()
		}()
		if p != nil {
			panic(p)
		}
	}()
	return fn(context.WithValue(ctx, spanKey{c}, sp))
}

// Middleware gives every request a fresh scope from its headers and cookies, a SERVER span,
// and reports a panic before passing it on. It works with net/http, Chi and gorilla/mux.
func (c *Client) Middleware(next http.Handler) http.Handler { return &handler{c: c, next: next} }

type handler struct {
	c    *Client
	next http.Handler
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, next := h.c, h.next
	if c == nil {
		c = Default()
	}
	if next == nil {
		next = http.DefaultServeMux
	}
	sw := &statusWriter{ResponseWriter: w}
	var seen *http.Request
	c.Serve(r, func() string { return pattern(seen) }, func(r *http.Request) int {
		seen = r
		next.ServeHTTP(sw, r)
		return sw.code()
	})
}

// pattern is the route ServeMux or Chi matched, without its method and host.
func pattern(r *http.Request) string {
	if r == nil {
		return ""
	}
	p := r.Pattern
	if m, rest, ok := strings.Cut(p, " "); ok && m != "" && !strings.Contains(m, "/") {
		p = strings.TrimSpace(rest)
	}
	if i := strings.Index(p, "/"); i > 0 {
		p = p[i:]
	}
	return p
}

// Serve runs one framework request: a fresh scope, a SERVER span named by route() once next
// returns its status, and a panic reported then passed on. Framework adapters build on it.
func (c *Client) Serve(r *http.Request, route func() string, next func(*http.Request) int) {
	if next == nil {
		return
	}
	if c.inert || r == nil {
		next(r)
		return
	}
	if outer, ok := r.Context().Value(spanKey{c}).(*span); ok && outer.kind == KindServer {
		c.nest(r, route, next)
		return
	}
	var ctx context.Context
	var sp *span
	func() {
		defer c.guard("Serve")
		ctx = c.ScopeFromRequest(r)
		s := c.scope(ctx)
		safe := func() (out string) {
			defer func() { _ = recover() }()
			if route != nil {
				out = route()
			}
			return out
		}
		s.route = safe
		sp = &span{c: c, traceID: s.traceID, spanID: s.rootID, parentID: s.parentID, kind: KindServer, start: time.Now(),
			recording: s.sampled, root: true, attrs: map[string]any{"http.request.method": r.Method, "server.address": host(r.Host)}}
		if r.URL != nil {
			sp.attrs["url.path"] = reducePath(r.URL.Path)
		}
		c.admit(sp)
		ctx = context.WithValue(ctx, spanKey{c}, sp)
	}()
	if sp == nil {
		next(r)
		return
	}
	status := 0
	defer func() {
		p := recover()
		func() {
			defer c.guard("Serve")
			if p != nil {
				c.capturePanic(ctx, p)
				status = 500
			}
			if status == 0 {
				status = 200
			}
			sp.name = r.Method
			if rt := c.scope(ctx).route(); rt != "" {
				sp.name += " " + rt
				sp.attrs["http.route"], sp.attrs["url.path"] = rt, rt
			}
			sp.attrs["http.response.status_code"] = status
			sp.failed = status >= 500
			c.identityAttrs(ctx, sp.attrs)
			sp.end()
		}()
		if p != nil {
			panic(p)
		}
	}()
	status = next(r.WithContext(ctx))
}

// nest runs a request a Serve further out already covers, as when Middleware wraps a router
// that has its own adapter: that Serve keeps the span and the panic, and takes this route when it has one.
func (c *Client) nest(r *http.Request, route func() string, next func(*http.Request) int) {
	if s := c.scope(r.Context()); route != nil {
		func() {
			defer c.guard("Serve")
			s.mu.Lock()
			defer s.mu.Unlock()
			outer := s.route
			s.route = func() (out string) {
				defer func() { _ = recover() }()
				if out = route(); out == "" && outer != nil {
					out = outer()
				}
				return out
			}
		}()
	}
	next(r)
}

func host(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return hostport
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 && (code >= 200 || code == http.StatusSwitchingProtocols) {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = 200
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) code() int                   { return w.status }
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *statusWriter) Flush()                      { _ = http.NewResponseController(w.ResponseWriter).Flush() }
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

// ReadFrom keeps io.Copy's sendfile path when the writer underneath has one.
func (w *statusWriter) ReadFrom(r io.Reader) (int64, error) {
	if w.status == 0 {
		w.status = 200
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		return rf.ReadFrom(r)
	}
	return io.Copy(w.ResponseWriter, r)
}

// RoundTripper makes a CLIENT span for each outgoing request and sends traceparent and baggage
// to TracePropagationTargets. base nil means http.DefaultTransport.
func (c *Client) RoundTripper(base http.RoundTripper) http.RoundTripper {
	return &roundTripper{c: c, base: base}
}

type roundTripper struct {
	c    *Client
	base http.RoundTripper
}

func (t *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	c, base := t.c, t.base
	if c == nil {
		c = Default()
	}
	if base == nil {
		base = http.DefaultTransport
	}
	if req == nil || c.inert || isInternal(req.Context()) {
		return base.RoundTrip(req)
	}
	var sp *span
	func() {
		defer c.guard("RoundTrip")
		ctx := req.Context()
		if trace, _, _ := c.traceOf(ctx); trace == "" || req.URL == nil {
			return
		}
		sp = c.newSpan(ctx, req.Method, KindClient)
		sp.attrs["http.request.method"], sp.attrs["url.full"], sp.attrs["server.address"] = req.Method, reduceURL(req.URL.String()), req.URL.Hostname()
		if c.propagates(req.URL.String(), req.URL.Hostname()) {
			req = req.Clone(ctx)
			flags := "00"
			if sp.recording {
				flags = "01"
			}
			req.Header.Set("traceparent", "00-"+sp.traceID+"-"+sp.spanID+"-"+flags)
			if bag := c.baggage(ctx); bag != "" {
				if old := req.Header.Get("baggage"); old != "" {
					bag = old + "," + bag
				}
				req.Header.Set("baggage", bag)
			}
		}
	}()
	res, err := base.RoundTrip(req)
	if sp != nil {
		func() {
			defer c.guard("RoundTrip")
			status := 0
			if res != nil {
				status = res.StatusCode
				sp.attrs["http.response.status_code"] = status
			}
			sp.failed = err != nil || status >= 500
			c.identityAttrs(req.Context(), sp.attrs)
			sp.end()
			c.AddBreadcrumb(req.Context(), Breadcrumb{Category: "http", Message: req.Method + " " + fmt.Sprint(sp.attrs["url.full"]), Data: map[string]any{"status_code": status}})
		}()
	}
	return res, err
}

// CloseIdleConnections passes on to the base transport, as http.Client expects of a wrapper.
func (t *roundTripper) CloseIdleConnections() {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	if b, ok := base.(interface{ CloseIdleConnections() }); ok {
		b.CloseIdleConnections()
	}
}

func (c *Client) propagates(full, hostname string) bool {
	for _, t := range c.o.TracePropagationTargets {
		if t == "" {
			continue
		}
		if strings.Contains(t, "://") {
			if strings.HasPrefix(full, t) {
				return true
			}
		} else if hostname == t || strings.HasSuffix(hostname, "."+t) {
			return true
		}
	}
	return false
}

func (c *Client) baggage(ctx context.Context) string {
	_, d, s := c.Identity(ctx)
	var parts []string
	if d != "" {
		parts = append(parts, "tasalio.device_id="+escape(d))
	}
	if s != "" {
		parts = append(parts, "tasalio.session_id="+escape(s))
	}
	return strings.Join(parts, ",")
}

func escape(s string) string {
	return strings.NewReplacer("%", "%25", ",", "%2C", ";", "%3B", "=", "%3D", " ", "%20").Replace(s)
}

func (c *Client) resource() map[string]any {
	r := map[string]any{"service.name": c.service, "deployment.environment.name": c.environment,
		"telemetry.sdk.name": lib, "telemetry.sdk.language": "go", "telemetry.sdk.version": Version}
	put(r, "service.version", c.release)
	return r
}

func otlpAttrs(m map[string]any) []map[string]any {
	out := []map[string]any{}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, map[string]any{"key": k, "value": otlpValue(m[k])})
	}
	return out
}

func otlpValue(v any) map[string]any {
	switch x := v.(type) {
	case string:
		return map[string]any{"stringValue": x}
	case bool:
		return map[string]any{"boolValue": x}
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return map[string]any{"stringValue": fmt.Sprint(x)}
		}
		return map[string]any{"doubleValue": x}
	case []any:
		values := []map[string]any{}
		for _, e := range x {
			values = append(values, otlpValue(e))
		}
		return map[string]any{"arrayValue": map[string]any{"values": values}}
	case map[string]any:
		return map[string]any{"kvlistValue": map[string]any{"values": otlpAttrs(x)}}
	case nil:
		return map[string]any{}
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return map[string]any{"intValue": strconv.FormatInt(rv.Int(), 10)}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"intValue": strconv.FormatUint(rv.Uint(), 10)}
	case reflect.Float32:
		return otlpValue(rv.Float())
	}
	return map[string]any{"stringValue": fmt.Sprint(v)}
}

// SlogHandler sends slog records at LogLevel (default Info) and above to Tasalio as logs, and an Error record
// carrying an error attribute also as an error. next, if not nil, gets every record as before.
func (c *Client) SlogHandler(next slog.Handler) slog.Handler { return &slogHandler{c: c, next: next} }

// Logger is a *slog.Logger that writes to Tasalio only.
func (c *Client) Logger() *slog.Logger { return slog.New(c.SlogHandler(nil)) }

type slogHandler struct {
	c     *Client
	next  slog.Handler
	attrs []slog.Attr
	group string
}

func (h *slogHandler) client() *Client {
	if h.c != nil {
		return h.c
	}
	return Default()
}

func (h *slogHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= h.client().o.LogLevel || h.next != nil && h.next.Enabled(ctx, l)
}

func (h *slogHandler) Handle(ctx context.Context, r slog.Record) error {
	var err error
	if h.next != nil && h.next.Enabled(ctx, r.Level) {
		err = h.next.Handle(ctx, r)
	}
	if r.Level >= h.client().o.LogLevel && !isInternal(ctx) {
		h.client().logRecord(ctx, r, h.attrs, h.group)
	}
	return err
}

func (h *slogHandler) WithAttrs(as []slog.Attr) slog.Handler {
	n := *h
	if h.next != nil {
		n.next = h.next.WithAttrs(as)
	}
	n.attrs = slices.Clone(h.attrs)
	for _, a := range as {
		a.Key = h.group + a.Key
		n.attrs = append(n.attrs, a)
	}
	return &n
}

func (h *slogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	n := *h
	if h.next != nil {
		n.next = h.next.WithGroup(name)
	}
	n.group = h.group + name + "."
	return &n
}

func (c *Client) logRecord(ctx context.Context, r slog.Record, pre []slog.Attr, group string) {
	set := c.now()
	if set == nil {
		return
	}
	defer c.guard("slog")
	ctx = ctxOr(ctx)
	attrs := map[string]any{}
	var failure error
	var add func(prefix string, a slog.Attr)
	add = func(prefix string, a slog.Attr) {
		v := a.Value.Resolve()
		key := prefix + a.Key
		switch {
		case v.Kind() == slog.KindGroup:
			for _, g := range v.Group() {
				add(key+".", g)
			}
			return
		case c.redacted(a.Key):
			attrs[key] = "[Filtered]"
			return
		}
		switch v.Kind() {
		case slog.KindString:
			attrs[key] = clip(v.String(), 8192)
		case slog.KindInt64:
			attrs[key] = v.Int64()
		case slog.KindUint64:
			attrs[key] = v.Uint64()
		case slog.KindFloat64:
			attrs[key] = v.Float64()
		case slog.KindBool:
			attrs[key] = v.Bool()
		case slog.KindDuration:
			attrs[key] = v.Duration().String()
		case slog.KindTime:
			attrs[key] = v.Time().UTC().Format(time.RFC3339Nano)
		default:
			if e, ok := v.Any().(error); ok {
				if failure == nil {
					failure = e
				}
				attrs[key] = clip(e.Error(), 8192)
				return
			}
			attrs[key] = c.clean(v.Any(), 2)
		}
	}
	for _, a := range pre {
		add("", a)
	}
	r.Attrs(func(a slog.Attr) bool {
		add(group, a)
		return true
	})
	if set.logs {
		c.identityAttrs(ctx, attrs)
		at := r.Time
		if at.IsZero() {
			at = time.Now()
		}
		item := map[string]any{"timeUnixNano": strconv.FormatInt(at.UnixNano(), 10), "observedTimeUnixNano": strconv.FormatInt(time.Now().UnixNano(), 10),
			"severityNumber": min(24, max(1, int(r.Level)+9)), "severityText": strings.ToLower(r.Level.String()), "body": clip(r.Message, 16384), "attributes": attrs}
		trace, spanID, _ := c.traceOf(ctx)
		put(item, "traceId", trace)
		put(item, "spanId", spanID)
		if item = c.hook(c.o.BeforeSendLog, item, "BeforeSendLog"); item != nil {
			a, _ := item["attributes"].(map[string]any)
			item["attributes"] = otlpAttrs(a)
			item["body"] = map[string]any{"stringValue": fmt.Sprint(item["body"])}
			c.q.add("log", item)
		} else {
			c.q.count("before_send", "log", 1)
		}
	}
	if failure != nil && r.Level >= slog.LevelError {
		c.report(ctx, set, c.exceptions(failure, callers()), "logger", false, Call{})
	}
}
