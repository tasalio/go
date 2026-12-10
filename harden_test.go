package tasalio_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tasalio/go"
	"github.com/tasalio/go/internal/selftest"
)

// ingest is a stub Tasalio that records what it was sent and misbehaves as asked.
type ingest struct {
	*httptest.Server
	mu    sync.Mutex
	got   []string // path and decoded body
	heads []http.Header
}

func newIngest(t *testing.T, fault string) *ingest {
	in := &ingest{}
	in.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			body, _ = gzip.NewReader(r.Body)
		}
		b, _ := io.ReadAll(body)
		in.mu.Lock()
		in.got = append(in.got, r.URL.Path+" "+string(b))
		in.heads = append(in.heads, r.Header.Clone())
		in.mu.Unlock()
		switch fault {
		case "slow":
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
		case "500", "429", "413":
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(map[string]int{"500": 500, "429": 429, "413": 413}[fault])
		case "reset":
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.(*net.TCPConn).SetLinger(0)
				conn.Close()
			}
		case "garbage":
			w.WriteHeader(202)
			w.Write([]byte("\x00\xff{not json"))
		default:
			w.WriteHeader(202)
			w.Write([]byte(`{"received":1,"rejected":0,"errors":[]}`))
		}
	}))
	t.Cleanup(in.Close)
	return in
}

func (in *ingest) sent() string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return strings.Join(in.got, "\n")
}

func client(t *testing.T, host string, o tasalio.Options) *tasalio.Client {
	o.Key, o.Host = "tsl_sk_test", host
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	c := tasalio.New(o)
	t.Cleanup(func() { c.Close(time.Second) })
	return c
}

// app is a service using every part of the SDK, the way the README sets it up.
func app(c *tasalio.Client) http.Handler {
	mux := http.NewServeMux()
	log := slog.New(c.SlogHandler(nil))
	mux.HandleFunc("GET /work/{id}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		c.SetUser(ctx, "42")
		c.Track(ctx, "worked", map[string]any{"n": 1})
		log.InfoContext(ctx, "working")
		c.CaptureException(ctx, errors.New("handled"))
		c.StartSpan(ctx, "step", func(context.Context) error { return nil })
		c.WithHeartbeat(ctx, "job", func(context.Context) error { return nil })
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /boom", func(http.ResponseWriter, *http.Request) { panic("boom") })
	return recoverer(c.Middleware(mux))
}

func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recover() != nil {
				w.WriteHeader(500)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// typical calls the app n times per route and returns the median answer of the slower route, failing on
// a changed status. A wait on the ingest slows every answer; one stalled answer is the machine's pause.
func typical(t *testing.T, h http.Handler, n int) time.Duration {
	srv := httptest.NewServer(h)
	defer srv.Close()
	took := map[string][]time.Duration{}
	for i := 0; i < n; i++ {
		for path, want := range map[string]int{"/work/7": 200, "/boom": 500} {
			start := time.Now()
			res, err := http.Get(srv.URL + path)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			took[path] = append(took[path], time.Since(start))
			if res.StatusCode != want {
				t.Errorf("%s answered %d, want %d", path, res.StatusCode, want)
			}
		}
	}
	var median time.Duration
	for _, route := range took {
		slices.Sort(route)
		median = max(median, route[n/2])
	}
	return median
}

func TestTheAppNeverNoticesTheIngest(t *testing.T) {
	plain := typical(t, recoverer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/boom" {
			panic("boom")
		}
		w.Write([]byte("ok"))
	})), 20)
	for _, fault := range []string{"ok", "down", "slow", "500", "429", "413", "reset", "garbage"} {
		t.Run(fault, func(t *testing.T) {
			in := newIngest(t, fault)
			host := in.URL
			if fault == "down" {
				in.Close()
			}
			// FlushAt 1 sends on every capture, and a send to a hanging ingest takes the 300 ms timeout.
			c := client(t, host, tasalio.Options{FlushAt: 1, RequestTimeoutMs: 300})
			if took := typical(t, app(c), 20); took > plain+200*time.Millisecond {
				t.Errorf("a typical answer took %s with the SDK, %s without", took, plain)
			}
			start := time.Now()
			ok := c.Close(500 * time.Millisecond)
			if took := time.Since(start); took > 1500*time.Millisecond {
				t.Errorf("Close took %s with a 500ms budget", took)
			}
			if ok != (fault == "ok" || fault == "garbage") {
				t.Errorf("Close returned %v", ok)
			}
		})
	}
}

func TestFlushKeepsItsDeadlineBehindAnotherFlush(t *testing.T) {
	in := newIngest(t, "slow")
	c := client(t, in.URL, tasalio.Options{})
	c.Track(context.Background(), "queued", nil)
	go c.Flush(5 * time.Second)
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if c.FlushWithContext(ctx) {
		t.Error("a flush that could not send returned true")
	}
	if took := time.Since(start); took > 400*time.Millisecond {
		t.Errorf("FlushWithContext took %s past a 100ms deadline", took)
	}
}

func TestHeartbeatsNeverHoldUpTheJob(t *testing.T) {
	in := newIngest(t, "slow")
	c := client(t, in.URL, tasalio.Options{})
	start := time.Now()
	c.WithHeartbeat(context.Background(), "nightly", func(context.Context) error { return nil })
	c.CheckIn(context.Background(), "nightly", "ok")
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("the job waited %s on its heartbeat", took)
	}
	ok := newIngest(t, "ok")
	c2 := client(t, ok.URL, tasalio.Options{})
	c2.WithHeartbeat(context.Background(), "nightly", func(context.Context) error { return errors.New("failed") })
	flushed := c2.Flush(time.Second)
	sent := ok.sent()
	began, failed := strings.Index(sent, `"status":"start"`), strings.Index(sent, `"output":"errors.errorString: failed"`)
	if !flushed || began < 0 || failed < began {
		t.Errorf("Flush did not send the check-ins in order:\n%s", ok.sent())
	}
}

func TestNoGoroutineOutlivesClose(t *testing.T) {
	in := newIngest(t, "ok")
	before := runtime.NumGoroutine()
	for i := 0; i < 3; i++ {
		c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: in.URL, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
		ctx := c.EnterScope(context.Background())
		c.CaptureException(ctx, errors.New("x"))
		c.Track(ctx, "y", nil)
		c.CheckIn(ctx, "z", "ok")
		c.Go(ctx, func(context.Context) {})
		c.Close(time.Second)
	}
	in.CloseClientConnections()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before {
		pprof.Lookup("goroutine").WriteTo(os.Stderr, 1)
		t.Errorf("%d goroutines after Close, %d before", n, before)
	}
}

func TestAContextWithoutScopeKeepsNoUser(t *testing.T) {
	in := newIngest(t, "ok")
	c := client(t, in.URL, tasalio.Options{})
	c.SetUser(context.Background(), "leaked")
	c.AddBreadcrumb(context.Background(), tasalio.Breadcrumb{Message: "leaked crumb"})
	c.CaptureException(c.EnterScope(context.Background()), errors.New("in a job"))
	c.CaptureException(context.Background(), errors.New("bare"))
	c.Flush(time.Second)
	if s := in.sent(); strings.Contains(s, `"user_id":"leaked"`) || strings.Contains(s, `"message":"leaked crumb"`) {
		t.Errorf("a bare context's user or breadcrumb was sent:\n%s", s)
	}
}

func TestGoForksTheScope(t *testing.T) {
	c := client(t, newIngest(t, "ok").URL, tasalio.Options{})
	ctx := c.EnterScope(context.Background())
	c.SetUser(ctx, "request-user")
	done := make(chan struct{})
	c.Go(ctx, func(ctx context.Context) { c.SetUser(ctx, "goroutine-user"); close(done) })
	<-done
	if u, _, _ := c.Identity(ctx); u != "request-user" {
		t.Errorf("the goroutine changed the request's user to %q", u)
	}
}

func explode() { panic("deep") }

func TestPanicStackEndsWhereItPanicked(t *testing.T) {
	exs := sent(t, func(c *tasalio.Client) {
		defer func() { recover() }()
		defer c.Recover(context.Background())
		explode()
	})
	frames := exs[0].(map[string]any)["stack"].([]any)
	if last := frames[len(frames)-1].(map[string]any); last["function"] != "explode" {
		t.Errorf("the top frame is %v, not the panic", last["function"])
	}
}

func TestClientDisconnectsAreNotCrashes(t *testing.T) {
	in := newIngest(t, "ok")
	c := client(t, in.URL, tasalio.Options{})
	h := recoverer(c.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(&net.OpError{Op: "write", Net: "tcp", Err: errors.New("write: broken pipe")})
	})))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	c.Flush(time.Second)
	if strings.Contains(in.sent(), "/v1/errors") {
		t.Errorf("a broken pipe was reported:\n%s", in.sent())
	}
}

func TestARequestSendsItsRouteSafeHeadersAndReducedURLs(t *testing.T) {
	in := newIngest(t, "ok")
	c := client(t, in.URL, tasalio.Options{})
	out := &http.Client{Transport: c.RoundTripper(&counting{})}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), "GET", "https://user:pass@api.example.com/v1/charges/ch_3NqLk2Ab9xYz0123?expand=1", nil)
		if res, err := out.Do(req); err == nil {
			res.Body.Close()
		}
		c.CaptureException(r.Context(), errors.New("x"))
	})
	r := httptest.NewRequest("GET", "/orders/48213?token=abc", nil)
	r.Header.Set("Referer", "https://app.example.com/u/dana@example.com?x=1")
	r.Header.Set("X-Api-Key", "k1")
	r.Header.Set("Stripe-Signature", "t=1,v1=2")
	r.Header.Set("CF-Connecting-IP", "203.0.113.7")
	c.Middleware(mux).ServeHTTP(httptest.NewRecorder(), r)
	c.Flush(time.Second)
	s := in.sent()
	for _, want := range []string{`"url":"/orders/{id}"`, `"Referer":"https://app.example.com/u/*"`, `"Host":"example.com"`, `"key":"url.path","value":{"stringValue":"/orders/{id}"}`,
		`"key":"url.full","value":{"stringValue":"https://api.example.com/v1/charges/*"}`, `"message":"GET https://api.example.com/v1/charges/*"`} {
		if !strings.Contains(s, want) {
			t.Errorf("sent no %s:\n%s", want, s)
		}
	}
	_, body, _ := strings.Cut(s[strings.Index(s, "/v1/errors "):], " ")
	var sentErrors struct {
		Errors []struct{ Request map[string]any }
	}
	json.NewDecoder(strings.NewReader(body)).Decode(&sentErrors)
	if h := fmt.Sprint(sentErrors.Errors[0].Request["headers"]); h != "map[Host:example.com Referer:https://app.example.com/u/*]" {
		t.Errorf("headers %s", h)
	}
}

func TestAHookThatCapturesDoesNotRecurse(t *testing.T) {
	in := newIngest(t, "ok")
	var c *tasalio.Client
	c = client(t, in.URL, tasalio.Options{BeforeSend: func(m map[string]any) map[string]any {
		c.CaptureException(context.Background(), errors.New("from the hook"))
		return m
	}})
	c.CaptureException(context.Background(), errors.New("original"))
	c.Flush(time.Second)
	if s := in.sent(); !strings.Contains(s, `"value":"original"`) || strings.Contains(s, `"value":"from the hook"`) {
		t.Errorf("sent:\n%s", s)
	}
}

func TestURLErrorsLoseTheirQuery(t *testing.T) {
	exs := sent(t, func(c *tasalio.Client) {
		c.CaptureException(context.Background(), fmt.Errorf("call: %w", &url.Error{Op: "Get", URL: "https://u:p@api.test/x?token=secret", Err: errors.New("timeout")}))
	})
	if v := fmt.Sprint(exs[0].(map[string]any)["value"]); strings.Contains(v, "secret") || strings.Contains(v, "u:p") || !strings.Contains(v, "https://api.test/x") {
		t.Errorf("value %q", v)
	}
}

type counting struct{ n int }

func (c *counting) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n++
	return &http.Response{StatusCode: 202, Body: io.NopCloser(bytes.NewReader(nil)), Header: http.Header{}}, nil
}

func TestTheSDKKeepsOffTheAppsDefaultTransport(t *testing.T) {
	in := newIngest(t, "ok")
	saved := http.DefaultTransport
	wrapped := &counting{}
	http.DefaultTransport = wrapped
	defer func() { http.DefaultTransport = saved }()
	c := client(t, in.URL, tasalio.Options{})
	c.Track(context.Background(), "x", nil)
	if !c.Flush(time.Second) || wrapped.n > 0 {
		t.Errorf("the SDK sent %d requests through the app's DefaultTransport", wrapped.n)
	}
}

func TestTheSelfTestContextIsHeldBackByNoSampleRate(t *testing.T) {
	in := newIngest(t, "")
	c := client(t, in.URL, tasalio.Options{ErrorSampleRate: tasalio.Ptr(0.0), EventSampleRate: tasalio.Ptr(0.0), TracesSampleRate: tasalio.Ptr(0.0)})
	for name, ctx := range map[string]context.Context{"sampled_out": context.Background(), "self_test": selftest.Context(context.Background())} {
		c.CaptureException(ctx, errors.New(name))
		c.Track(ctx, name, nil)
		c.StartSpan(ctx, name, func(context.Context) error { return nil })
	}
	c.Flush(time.Second)
	sent := in.sent()
	for _, want := range []string{`"value":"self_test"`, `"name":"self_test","payload"`, `"name":"self_test","spanId"`} {
		if !strings.Contains(sent, want) {
			t.Errorf("the self test's %s was not sent:\n%s", want, sent)
		}
	}
	if strings.Contains(sent, `"sampled_out"`) {
		t.Errorf("a sample rate of 0 let something through:\n%s", sent)
	}
}

func TestEverySurfaceFiltersRedactedKeys(t *testing.T) {
	v := func(n int) string { return strings.Repeat("z", 9) + fmt.Sprint(n) } // a literal would show in the source context
	in := newIngest(t, "ok")
	c := client(t, in.URL, tasalio.Options{Tags: map[string]string{"deploy_token": v(0)}})
	c.WithScope(context.Background(), func(ctx context.Context) error {
		c.Identify(ctx, "u1", map[string]any{"password": v(1)}, map[string]any{"api_key": v(2)})
		c.Register(ctx, map[string]any{"session_id": v(4)})
		c.Track(ctx, "signed_in", map[string]any{"secret": v(3)})
		c.SetTag(ctx, "auth", v(5))
		c.SetContext(ctx, "cookie", v(6))
		c.AddBreadcrumb(ctx, tasalio.Breadcrumb{Message: "m", Data: map[string]any{"jwt": v(7)}})
		c.Logger().InfoContext(ctx, "log", "csrf", v(8))
		c.CaptureException(ctx, errors.New("x"), tasalio.Call{Tags: map[string]string{"bearer": v(9)}, Context: map[string]any{"pwd": v(10)}})
		c.SendSpan(tasalio.SpanData{TraceID: strings.Repeat("a", 32), SpanID: strings.Repeat("b", 16), Name: "s", Start: time.Now(), End: time.Now(), Attributes: map[string]any{"credential": v(11)}})
		return nil
	})
	c.Flush(time.Second)
	s := in.sent()
	if strings.Contains(s, "zzzzzzzzz") {
		t.Errorf("sent a redacted value:\n%s", s)
	}
	if n := strings.Count(s, "[Filtered]"); n < 12 {
		t.Errorf("%d values filtered, want 12:\n%s", n, s)
	}
}

func TestSpansFromAnotherTracerKeepTheirIdentity(t *testing.T) {
	in := newIngest(t, "ok")
	c := client(t, in.URL, tasalio.Options{})
	c.SendSpan(tasalio.SpanData{TraceID: strings.Repeat("a", 32), SpanID: strings.Repeat("b", 16), Name: "s", Start: time.Now(), End: time.Now(),
		Attributes: map[string]any{"user.id": "u1", "session.id": "s1", "device.id": "d1", "session.token": "t1"}})
	c.Flush(time.Second)
	s := in.sent()
	for _, want := range []string{`"key":"user.id","value":{"stringValue":"u1"}`, `"key":"session.id","value":{"stringValue":"s1"}`,
		`"key":"device.id","value":{"stringValue":"d1"}`, `"key":"session.token","value":{"stringValue":"[Filtered]"}`} {
		if !strings.Contains(s, want) {
			t.Errorf("sent no %s:\n%s", want, s)
		}
	}
}
