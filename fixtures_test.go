package tasalio

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The fixture runner: every case of spec/fixtures for our capabilities, against the public API,
// with a scripted transport in place of the network. It asserts only on what was sent.

type scripted struct {
	Endpoint string            `json:"endpoint"`
	Status   int               `json:"status"`
	Body     any               `json:"body"`
	Headers  map[string]string `json:"headers"`
}

type wire struct {
	client, path string
	query        map[string]string
	header       http.Header
	body         any
}

type mock struct {
	mu        sync.Mutex
	client    string
	script    *[]scripted
	sent      *[]wire
	host      *[]wire
	config    any
	cfgStatus int
	hang      bool
}

func (m *mock) RoundTrip(req *http.Request) (*http.Response, error) {
	if m.hang {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	raw := []byte{}
	if req.Body != nil {
		raw, _ = io.ReadAll(req.Body)
	}
	if req.Header.Get("Content-Encoding") == "gzip" {
		z, err := gzip.NewReader(bytes.NewReader(raw))
		if err == nil {
			raw, _ = io.ReadAll(z)
		}
	}
	var body any
	if json.Unmarshal(raw, &body) != nil {
		body = string(raw)
	}
	path := strings.TrimSuffix(req.URL.Path, "/")
	if path == "/v1/config" {
		status := m.cfgStatus
		if status == 0 {
			status = 200
		}
		cfg, _ := json.Marshal(m.config)
		return reply(status, json.RawMessage(strings.ReplaceAll(string(cfg), `"$lib"`, `"`+lib+`"`)), nil), nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	q := map[string]string{}
	for k := range req.URL.Query() {
		q[k] = req.URL.Query().Get(k)
	}
	*m.sent = append(*m.sent, wire{client: m.client, path: path, query: q, header: req.Header.Clone(), body: body})
	for i, r := range *m.script {
		if r.Endpoint == "" || r.Endpoint == path {
			*m.script = append((*m.script)[:i:i], (*m.script)[i+1:]...)
			if r.Status == 0 {
				return nil, errors.New("network failure")
			}
			return reply(r.Status, r.Body, r.Headers), nil
		}
	}
	switch {
	case strings.HasPrefix(path, "/v1/check-ins/"):
		return reply(200, map[string]any{"ok": true}, nil), nil
	case path == "/v1/logs" || path == "/v1/traces":
		return reply(200, map[string]any{}, nil), nil
	}
	return reply(202, map[string]any{"received": 1, "rejected": 0, "errors": []any{}}, nil), nil
}

func reply(status int, body any, headers map[string]string) *http.Response {
	b, _ := json.Marshal(body)
	h := http.Header{}
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(bytes.NewReader(b))}
}

// levels records what the SDK logged.
type levels struct {
	mu    sync.Mutex
	count map[slog.Level]int
	panic bool
}

func (l *levels) Enabled(context.Context, slog.Level) bool { return true }
func (l *levels) Handle(_ context.Context, r slog.Record) error {
	if l.panic {
		panic("logger throws")
	}
	l.mu.Lock()
	l.count[r.Level]++
	l.mu.Unlock()
	return nil
}
func (l *levels) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *levels) WithGroup(string) slog.Handler      { return l }

func levelOf(name string) slog.Level {
	switch name {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "error":
		return slog.LevelError
	}
	return slog.LevelWarn
}

type step struct {
	Do       string   `json:"do"`
	Args     []any    `json:"args"`
	Client   string   `json:"client"`
	Steps    []step   `json:"steps"`
	Branches [][]step `json:"branches"`
	Returns  any      `json:"returns"`
	Throws   *string  `json:"throws"`
	Await    *bool    `json:"await"`
	WithinMs int      `json:"withinMs"`
}

type scenario struct {
	Name         string            `json:"name"`
	Capability   string            `json:"capability"`
	Clients      []string          `json:"clients"`
	Options      any               `json:"options"`
	Respond      []scripted        `json:"respond"`
	Config       any               `json:"config"`
	ConfigStatus int               `json:"configStatus"`
	Steps        []step            `json:"steps"`
	Expect       map[string]any    `json:"expect"`
	Host         []string          `json:"host"`
	Kinds        map[string]string `json:"-"`
}

type run struct {
	t       *testing.T
	clients map[string]*Client
	first   string
	sent    []wire
	host    []wire
	logs    *levels
	closes  map[string]chan bool
	hostile bool
}

var capabilities = map[string]bool{"common": true, "server": true, "otlp": true, "heartbeats": true, "config": true}

func skipped(t *testing.T) map[string]string {
	var spec struct{ Skipped map[string]string }
	b, err := os.ReadFile("tasalio-spec.json")
	if err != nil || json.Unmarshal(b, &spec) != nil {
		t.Fatal("tasalio-spec.json unreadable")
	}
	return spec.Skipped
}

func load(t *testing.T, file string) []scenario {
	b, err := os.ReadFile("spec/fixtures/" + file)
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Scenarios []scenario `json:"scenarios"`
		Cases     []scenario `json:"cases"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return append(f.Scenarios, f.Cases...)
}

func TestFixtures(t *testing.T) {
	skip := skipped(t)
	for _, file := range []string{"scenarios.json", "otlp.json", "heartbeats.json", "config.json", "hostile.json"} {
		for _, sc := range load(t, file) {
			t.Run(file+"/"+sc.Name, func(t *testing.T) {
				if reason, ok := skip[sc.Name]; ok {
					t.Skip(reason)
				}
				if !capabilities[sc.Capability] {
					t.Skip("capability " + sc.Capability)
				}
				r := &run{t: t, clients: map[string]*Client{}, logs: &levels{count: map[slog.Level]int{}}, closes: map[string]chan bool{}, hostile: file == "hostile.json"}
				r.start(sc)
				// The steps run as one unit of work, as a request handler or a job would.
				ctx := context.Background()
				for _, c := range r.clients {
					ctx = c.EnterScope(ctx)
				}
				r.steps(ctx, sc.Steps)
				for _, c := range r.clients {
					if !c.inert {
						<-c.pingsSent()
					}
				}
				r.check(sc.Expect)
				for _, c := range r.clients {
					c.Close(0)
				}
			})
		}
	}
}

func (r *run) start(sc scenario) {
	names := sc.Clients
	if len(names) == 0 {
		names = []string{"default"}
	}
	r.first = names[0]
	script := append([]scripted(nil), sc.Respond...)
	opts, _ := r.value(sc.Options).(map[string]any)
	for _, name := range names {
		m := &mock{client: name, script: &script, sent: &r.sent, host: &r.host, config: sc.Config, cfgStatus: sc.ConfigStatus}
		if m.config == nil {
			m.config = map[string]any{}
		}
		logger := slog.New(r.logs)
		o := Options{Key: "tsl_sk_test_" + name, Host: "https://ingest.test", Transport: m, Logger: logger, FlushIntervalMs: 600000, Service: "fixtures"}
		var initial map[string]any
		for k, v := range opts {
			switch k {
			case "release":
				o.Release, _ = v.(string)
			case "environment":
				o.Environment, _ = v.(string)
			case "service":
				o.Service, _ = v.(string)
			case "enabled":
				b, _ := v.(bool)
				o.Enabled = &b
			case "traces":
				b, _ := v.(bool)
				o.Traces = &b
			case "key", "writeKey":
				o.Key, _ = v.(string)
			case "tracesSampleRate", "eventSampleRate":
				f, _ := v.(float64)
				if k == "tracesSampleRate" {
					o.TracesSampleRate = &f
				} else {
					o.EventSampleRate = &f
				}
			case "shutdownTimeoutMs", "shutdownTimeout":
				f, _ := v.(float64)
				o.ShutdownTimeoutMs = int(f)
			case "tracePropagationTargets", "ignoreErrors", "redactedKeys", "propagateIdentity", "denyUrls":
				var list []string
				for _, x := range anyList(v) {
					list = append(list, str(x))
				}
				switch k {
				case "tracePropagationTargets":
					o.TracePropagationTargets = list
				case "ignoreErrors":
					o.IgnoreErrors = list
				case "redactedKeys":
					o.RedactedKeys = list
				}
			case "initialScope":
				initial, _ = v.(map[string]any)
				tags := map[string]string{}
				for tk, tv := range anyMap(initial["tags"]) {
					tags[tk] = str(tv)
				}
				o.Tags = tags
			case "hooks":
				switch v {
				case "poisonProperty":
					o.BeforeTrack = func(m map[string]any) map[string]any {
						if m["name"] == "poison" {
							m["poison"] = math.NaN()
						}
						return m
					}
				case "allThrow":
					boom := func(map[string]any) map[string]any { panic("hook throws") }
					o.BeforeSend, o.BeforeTrack, o.BeforeBreadcrumb, o.BeforeSendLog, o.BeforeSendSpan = boom, boom, boom, boom, boom
				}
			case "logger":
				r.logs.panic = v == "throws"
			case "transport":
				if v == "throws" {
					o.Transport = throwing{}
				}
			case "$runtime":
				m.hang = v == "unreachableHost"
			}
		}
		c := New(o)
		if c.configLoaded != nil && !c.inert && !m.hang {
			<-c.configLoaded
		}
		if id := str(initial["userId"]); id != "" {
			c.SetUser(context.Background(), id)
		}
		r.clients[name] = c
	}
}

type throwing struct{}

func (throwing) RoundTrip(*http.Request) (*http.Response, error) { panic("transport throws") }

func (r *run) client(s step) *Client {
	if s.Client != "" {
		return r.clients[s.Client]
	}
	return r.clients[r.first]
}

// value renders error(…), hostile(…), props(N) and the rest of the fixture vocabulary into Go values.
func (r *run) value(v any) any {
	switch x := v.(type) {
	case string:
		if m := regexp.MustCompile(`^error\((.*)\)$`).FindStringSubmatch(x); m != nil {
			return errors.New(m[1])
		}
		if m := regexp.MustCompile(`^hostile\((.*)\)$`).FindStringSubmatch(x); m != nil {
			return hostile(m[1])
		}
		if m := regexp.MustCompile(`^props\((\d+)\)$`).FindStringSubmatch(x); m != nil {
			n, _ := strconv.Atoi(m[1])
			out := map[string]any{}
			for i := 0; i < n; i++ {
				out[fmt.Sprintf("p%03d", i)] = "v"
			}
			return out
		}
		return x
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = r.value(e)
		}
		return out
	case []any:
		out := []any{}
		for _, e := range x {
			out = append(out, r.value(e))
		}
		return out
	}
	return v
}

type throwingValue struct{}

func (throwingValue) MarshalJSON() ([]byte, error) { panic("accessor throws") }
func (throwingValue) String() string               { panic("accessor throws") }

type node struct{ Next *node }

func hostile(kind string) any {
	switch kind {
	case "cycle":
		m := map[string]any{}
		m["a"] = map[string]any{"b": m}
		return m
	case "throwing_accessor":
		return throwingValue{}
	case "self_replicating":
		n := &node{}
		n.Next = n
		return n
	case "no_json_form":
		return map[string]any{"nan": math.NaN(), "inf": math.Inf(1), "fn": func() {}, "ch": make(chan int), "c": complex(1, 2)}
	case "deep":
		var v any = "bottom"
		for i := 0; i < 20000; i++ {
			v = map[string]any{"d": v}
		}
		return v
	case "huge":
		return strings.Repeat("x", 5<<20)
	case "bad_text":
		return "bad \xff\xfe text"
	case "integer":
		return 42
	case "object":
		return map[string]any{}
	case "list_of_null":
		return []any{nil}
	}
	return nil
}

func str(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	}
	return ""
}

func anyMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func anyList(v any) []any {
	l, _ := v.([]any)
	return l
}

func arg(args []any, i int) any {
	if i < len(args) {
		return args[i]
	}
	return nil
}

func call(v any) Call {
	m := anyMap(v)
	h, _ := m["handled"].(bool)
	_, has := m["handled"]
	c := Call{UserID: str(m["userId"]), DeviceID: str(m["deviceId"]), Unhandled: has && !h, Context: anyMap(m["context"])}
	return c
}

func (r *run) steps(ctx context.Context, steps []step) (any, error) {
	var out any
	for _, s := range steps {
		var err error
		var next context.Context
		start := time.Now()
		out, next, err = r.step(ctx, s)
		if next != nil {
			ctx = next
		}
		if s.WithinMs > 0 && time.Since(start) > time.Duration(s.WithinMs)*time.Millisecond {
			r.t.Errorf("%s took %s, more than %dms", s.Do, time.Since(start), s.WithinMs)
		}
		if s.Throws != nil {
			if err == nil || err.Error() != *s.Throws {
				r.t.Errorf("%s: want error %q, got %v", s.Do, *s.Throws, err)
			}
			err = nil
		} else if s.Returns != nil && !same(s.Returns, out) {
			r.t.Errorf("%s returned %v, want %v", s.Do, out, s.Returns)
		}
		if s.Do == "throw" || err != nil {
			return nil, err
		}
		if s.Do == "value" {
			return out, nil
		}
	}
	return nil, nil
}

func same(want, got any) bool {
	return fmt.Sprint(want) == fmt.Sprint(got)
}

func (r *run) step(ctx context.Context, s step) (out any, next context.Context, err error) {
	c := r.client(s)
	args := make([]any, len(s.Args))
	for i, a := range s.Args {
		args[i] = r.value(a)
	}
	nested := func(ctx context.Context) error {
		v, err := r.steps(ctx, s.Steps)
		out = v
		return err
	}
	switch s.Do {
	case "value":
		return arg(args, 0), nil, nil
	case "throw":
		return nil, nil, errors.New(str(arg(args, 0)))
	case "yield":
		time.Sleep(2 * time.Millisecond)
	case "flush":
		return c.Flush(0), nil, nil
	case "close":
		if s.Await != nil && !*s.Await {
			done := make(chan bool, 1)
			r.closes[s.Client] = done
			go func() { done <- c.Close(0) }()
			for !c.closing.Load() {
				time.Sleep(time.Millisecond)
			}
			return nil, nil, nil
		}
		return c.Close(0), nil, nil
	case "awaitClose":
		return <-r.closes[s.Client], nil, nil
	case "track":
		c.Track(ctx, str(arg(args, 0)), anyMap(arg(args, 1)), call(arg(args, 2)))
	case "identify":
		id := str(arg(args, 0))
		c.Identify(ctx, id, anyMap(arg(args, 1)), anyMap(arg(args, 2)), call(arg(args, 3)))
	case "captureException":
		e, _ := arg(args, 0).(error)
		c.CaptureException(ctx, e, call(arg(args, 1)))
	case "captureMessage":
		c.CaptureMessage(ctx, str(arg(args, 0)), call(arg(args, 1)))
	case "setUser":
		id := str(arg(args, 0))
		if m := anyMap(arg(args, 0)); m != nil {
			id = str(m["id"])
		}
		c.SetUser(ctx, id)
	case "setTag":
		c.SetTag(ctx, str(arg(args, 0)), str(arg(args, 1)))
	case "setTags":
		tags := map[string]string{}
		for k, v := range anyMap(arg(args, 0)) {
			tags[k] = str(v)
		}
		c.SetTags(ctx, tags)
	case "setContext":
		if m := anyMap(arg(args, 0)); m != nil && len(args) == 1 {
			for k, v := range m {
				c.SetContext(ctx, k, v)
			}
		} else {
			c.SetContext(ctx, str(arg(args, 0)), arg(args, 1))
		}
	case "register":
		c.Register(ctx, anyMap(arg(args, 0)))
	case "unregister":
		c.Unregister(ctx, str(arg(args, 0)))
	case "reset":
		c.Reset(ctx)
	case "addBreadcrumb":
		m := anyMap(arg(args, 0))
		c.AddBreadcrumb(ctx, Breadcrumb{Message: str(m["message"]), Data: anyMap(m["data"])})
	case "withScope":
		if s.Steps == nil {
			return nil, nil, c.WithScope(ctx, nil)
		}
		err = c.WithScope(ctx, nested)
		return out, nil, err
	case "enterScope":
		if s.Steps == nil {
			c.EnterScope(nil) //lint:ignore SA1012 a nil context on purpose
			return nil, nil, nil
		}
		err = nested(c.EnterScope(ctx))
		return out, nil, err
	case "scopeFromRequest":
		req := httptest.NewRequest("GET", "/", nil).WithContext(ctx)
		for k, v := range anyMap(anyMap(arg(args, 0))["headers"]) {
			req.Header.Set(k, str(v))
		}
		if anyMap(arg(args, 0)) == nil {
			return nil, c.ScopeFromRequest(nil), nil
		}
		return nil, c.ScopeFromRequest(req), nil
	case "parallel":
		var wg sync.WaitGroup
		for _, b := range s.Branches {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r.steps(ctx, b)
			}()
		}
		wg.Wait()
	case "request", "requestThatThrows":
		m := anyMap(arg(args, 0))
		method, path := str(m["method"]), str(m["path"])
		if method == "" {
			method, path = "GET", "/"
		}
		req := httptest.NewRequest(method, "http://app.test"+path, nil).WithContext(ctx)
		for k, v := range anyMap(m["headers"]) {
			req.Header.Set(k, str(v))
		}
		status := int(anyFloat(m["status"]))
		if status == 0 {
			status = 200
		}
		func() {
			defer func() {
				if p := recover(); p != nil && s.Do == "request" {
					r.t.Errorf("request panicked: %v", p)
				}
			}()
			c.Serve(req, func() string { return str(m["route"]) }, func(req *http.Request) int {
				if s.Do == "requestThatThrows" {
					panic(str(arg(args, 0)))
				}
				if err := nested(req.Context()); err != nil {
					return 500
				}
				return status
			})
		}()
	case "logger.debug", "logger.info", "logger.warn", "logger.error", "logger.fatal":
		var attrs []any
		for k, v := range anyMap(arg(args, 1)) {
			attrs = append(attrs, k, v)
		}
		level := levelOf(strings.TrimPrefix(s.Do, "logger."))
		c.Logger().Log(ctx, level, str(arg(args, 0)), attrs...)
	case "startSpan":
		err = c.StartSpan(ctx, str(arg(args, 0)), nested)
		return out, nil, err
	case "repeat":
		for i := 0; i < int(anyFloat(arg(args, 0))); i++ {
			r.steps(ctx, s.Steps)
		}
	case "hostFetch":
		target := &mock{client: "host", script: &[]scripted{}, sent: &r.host}
		req, _ := http.NewRequestWithContext(ctx, "GET", str(arg(args, 0)), nil)
		if res, err := (&http.Client{Transport: c.RoundTripper(target)}).Do(req); err == nil {
			res.Body.Close()
		}
	case "withHeartbeat":
		err = c.WithHeartbeat(ctx, str(arg(args, 0)), nested)
		return out, nil, err
	case "checkIn":
		c.CheckIn(ctx, str(arg(args, 0)), str(arg(args, 1)), "")
	default:
		if !r.hostile {
			r.t.Fatalf("unknown step %q", s.Do)
		}
	}
	return nil, nil, nil
}

func anyFloat(v any) float64 {
	f, _ := v.(float64)
	return f
}

// items are the records on the wire for one endpoint, flattened as the fixtures describe them.
func (r *run) items(client, endpoint, kind string) []map[string]any {
	var out []map[string]any
	for _, w := range r.sent {
		if client != "" && w.client != client || w.path != endpoint && !(kind == "checkIn" && strings.HasPrefix(w.path, "/v1/check-ins/")) {
			continue
		}
		body := anyMap(w.body)
		switch {
		case kind == "checkIn":
			parts := strings.Split(strings.TrimPrefix(w.path, "/v1/check-ins/"), "/")
			signal := ""
			if len(parts) > 1 {
				signal = parts[1]
			}
			out = append(out, map[string]any{"token": parts[0], "signal": signal, "rid": w.query["rid"], "body": fmt.Sprint(w.body)})
		case endpoint == "/v1/logs" || endpoint == "/v1/traces":
			for _, rl := range append(anyList(body["resourceLogs"]), anyList(body["resourceSpans"])...) {
				res := flatAttrs(anyMap(anyMap(rl)["resource"])["attributes"])
				for _, sl := range append(anyList(anyMap(rl)["scopeLogs"]), anyList(anyMap(rl)["scopeSpans"])...) {
					for _, rec := range append(anyList(anyMap(sl)["logRecords"]), anyList(anyMap(sl)["spans"])...) {
						m := anyMap(rec)
						m["attributes"] = flatAttrs(m["attributes"])
						m["resource"] = res
						if b := anyMap(m["body"]); b != nil {
							m["body"] = b["stringValue"]
						}
						out = append(out, m)
					}
				}
			}
		case kind == "identify":
			for _, i := range anyList(body["identify"]) {
				out = append(out, anyMap(i))
			}
		default:
			for _, i := range append(anyList(body["batch"]), anyList(body["errors"])...) {
				out = append(out, anyMap(i))
			}
		}
	}
	return out
}

func flatAttrs(v any) map[string]any {
	out := map[string]any{}
	for _, a := range anyList(v) {
		m := anyMap(a)
		val := anyMap(m["value"])
		for _, k := range []string{"stringValue", "boolValue", "doubleValue", "intValue"} {
			if x, ok := val[k]; ok {
				if k == "intValue" {
					f, _ := strconv.ParseFloat(str(x), 64)
					x = f
				}
				out[str(m["key"])] = x
			}
		}
	}
	return out
}

func match(want, got any, labels map[string]any) bool {
	switch w := want.(type) {
	case nil:
		switch g := got.(type) {
		case nil:
			return true
		case string:
			return g == ""
		case map[string]any:
			return len(g) == 0
		case []any:
			return len(g) == 0
		}
		return false
	case string:
		if w == "any" {
			return got != nil && got != ""
		}
		return got == w
	case map[string]any:
		if s, ok := w["contains"].(string); ok && len(w) == 1 {
			g, _ := got.(string)
			return strings.Contains(g, s)
		}
		if s, ok := w["pattern"].(string); ok && len(w) == 1 {
			g, _ := got.(string)
			return regexp.MustCompile(s).MatchString(g)
		}
		if s, ok := w["equals"].(string); ok && len(w) == 1 {
			return got == labels[s]
		}
		g, _ := got.(map[string]any)
		for k, v := range w {
			if !match(v, g[k], labels) {
				return false
			}
		}
		return true
	case []any:
		g := anyList(got)
		if len(g) < len(w) {
			return false
		}
		for i := range w {
			if !match(w[i], g[i], labels) {
				return false
			}
		}
		return true
	case float64:
		switch g := got.(type) {
		case float64:
			return g == w
		case int:
			return float64(g) == w
		}
		return false
	}
	return fmt.Sprint(want) == fmt.Sprint(got)
}

func (r *run) check(expect map[string]any) {
	t := r.t
	labels := map[string]any{}
	for path, n := range anyMap(expect["requests"]) {
		count := 0
		for _, w := range r.sent {
			body := anyMap(w.body)
			if w.path == path && (len(anyList(body["batch"]))+len(anyList(body["identify"]))+len(anyList(body["errors"])) > 0 || len(r.itemsOf(w)) > 0) {
				count++
			}
		}
		if count != int(n.(float64)) {
			t.Errorf("%s: %d requests with records, want %v", path, count, n)
		}
	}
	find := func(e map[string]any) []map[string]any {
		kind := "item"
		for _, k := range []string{"identify", "checkIn"} {
			if _, ok := e[k]; ok {
				kind = k
			}
		}
		endpoint := str(e["endpoint"])
		var hits []map[string]any
		for _, it := range r.items(str(e["client"]), endpoint, kind) {
			if !match(e[kind], it, labels) {
				continue
			}
			ok := true
			for f, l := range anyMap(e["same"]) {
				ok = ok && it[f] != nil && it[f] == labels[str(l)]
			}
			for f, l := range anyMap(e["differs"]) {
				ok = ok && it[f] != nil && it[f] != labels[str(l)]
			}
			if m := anyMap(e["maxTopLevelKeys"]); m != nil {
				n := 0
				for _, of := range anyList(m["of"]) {
					n += len(anyMap(it[str(of)]))
				}
				ok = ok && n <= int(anyFloat(m["max"]))
			}
			if ok {
				hits = append(hits, it)
			}
		}
		return hits
	}
	for _, e := range anyList(expect["sent"]) {
		e := anyMap(e)
		hits := find(e)
		if len(hits) == 0 {
			t.Errorf("nothing sent matches %v\nsent: %s", e, r.dump())
			continue
		}
		for f, l := range anyMap(e["capture"]) {
			labels[str(l)] = hits[0][f]
		}
	}
	for _, e := range anyList(expect["notSent"]) {
		if hits := find(anyMap(e)); len(hits) > 0 {
			t.Errorf("sent what must not be: %v", hits[0])
		}
	}
	for msg, n := range anyMap(expect["errorCount"]) {
		count := 0
		for _, it := range r.items("", "/v1/errors", "item") {
			if ex := anyMap(arg(anyList(it["exceptions"]), 0)); ex["value"] == msg {
				count++
			}
		}
		if count != int(n.(float64)) {
			t.Errorf("error %q sent %d times, want %v", msg, count, n)
		}
	}
	for _, e := range anyList(expect["report"]) {
		e := anyMap(e)
		sum := 0.0
		for _, w := range r.sent {
			for _, d := range anyList(anyMap(anyMap(w.body)["client_report"])["discarded"]) {
				d := anyMap(d)
				if d["reason"] == e["reason"] && d["category"] == e["category"] {
					sum += anyFloat(d["quantity"])
				}
			}
		}
		if sum != anyFloat(e["quantity"]) {
			t.Errorf("report %v: counted %v\nsent: %s", e, sum, r.dump())
		}
	}
	if n, ok := expect["spanCount"]; ok {
		if got := len(r.items("", "/v1/traces", "item")); got != int(n.(float64)) {
			t.Errorf("%d spans sent, want %v", got, n)
		}
	}
	for _, h := range anyList(expect["hostRequests"]) {
		h := anyMap(h)
		found := false
		for _, w := range r.host {
			if w.path != "" && strings.HasPrefix(str(h["url"]), "https://") && strings.HasSuffix(str(h["url"]), w.path) {
				ok := true
				for k, v := range anyMap(h["headers"]) {
					ok = ok && match(v, w.header.Get(k), labels)
				}
				found = found || ok
			}
		}
		if !found {
			t.Errorf("no host request matches %v", h)
		}
	}
	switch l := expect["logged"].(type) {
	case []any:
		for _, name := range l {
			if r.logs.count[levelOf(str(name))] == 0 {
				t.Errorf("nothing logged at %v", name)
			}
		}
	case map[string]any:
		if got := r.logs.count[levelOf(str(l["level"]))]; got != int(anyFloat(l["count"])) {
			t.Errorf("logged %d lines at %v, want %v", got, l["level"], l["count"])
		}
	}
}

func (r *run) itemsOf(w wire) []map[string]any {
	saved := r.sent
	r.sent = []wire{w}
	defer func() { r.sent = saved }()
	if w.path == "/v1/logs" || w.path == "/v1/traces" {
		return r.items("", w.path, "item")
	}
	return nil
}

func (r *run) dump() string {
	var b strings.Builder
	for _, w := range r.sent {
		j, _ := json.Marshal(w.body)
		fmt.Fprintf(&b, "  %s %s %s\n", w.client, w.path, clip(string(j), 600))
	}
	return b.String()
}
