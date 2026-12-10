package tasalio_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tasalio/go"
)

type discard struct{}

func (discard) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		io.Copy(io.Discard, r.Body)
	}
	return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
}

func benchClient(b testing.TB) *tasalio.Client {
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: "https://ingest.test", Transport: discard{}, FlushIntervalMs: 3600000,
		HandleSignals: tasalio.Ptr(false), MaxLogsPerSecond: tasalio.Ptr(0), Logger: slog.New(slog.DiscardHandler)})
	b.Cleanup(func() { c.Close(time.Second) })
	return c
}

var plain = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })

func serve(b *testing.B, h http.Handler) {
	r := httptest.NewRequest("GET", "/orders/7", nil)
	r.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15")
	b.ReportAllocs()
	for b.Loop() {
		h.ServeHTTP(httptest.NewRecorder(), r)
	}
}

func BenchmarkMiddleware(b *testing.B) {
	b.Run("without", func(b *testing.B) { serve(b, plain) })
	b.Run("with", func(b *testing.B) { serve(b, benchClient(b).Middleware(plain)) })
}

func BenchmarkCaptureException(b *testing.B) {
	c := benchClient(b)
	ctx := c.EnterScope(context.Background())
	err := errors.New("boom")
	b.ReportAllocs()
	for b.Loop() {
		c.CaptureException(ctx, err, tasalio.Call{Tags: map[string]string{"n": "x"}})
	}
}

func BenchmarkTrack(b *testing.B) {
	c := benchClient(b)
	ctx := c.EnterScope(context.Background())
	b.ReportAllocs()
	for b.Loop() {
		c.Track(ctx, "order_placed", map[string]any{"total_cents": 1480, "plan": "pro"})
	}
}

func BenchmarkSlogHandle(b *testing.B) {
	c := benchClient(b)
	log := slog.New(c.SlogHandler(nil))
	ctx := c.EnterScope(context.Background())
	b.ReportAllocs()
	for b.Loop() {
		log.InfoContext(ctx, "order placed", "order", 7, "plan", "pro")
	}
}

// BenchmarkSend is the CPU of one batch of 100 events on the send path: body, gzip, request.
func BenchmarkSend(b *testing.B) {
	c := benchClient(b)
	ctx := c.EnterScope(context.Background())
	b.ReportAllocs()
	for b.Loop() {
		for range 100 {
			c.Track(ctx, "order_placed", map[string]any{"total_cents": 1480, "plan": "pro"})
		}
		c.Flush(time.Second)
	}
}

// BenchmarkCaptureExceptionFirst is an error seen for the first time: its frames are read and it is queued.
func BenchmarkCaptureExceptionFirst(b *testing.B) {
	c := benchClient(b)
	ctx := c.EnterScope(context.Background())
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		c.CaptureException(ctx, errors.New("boom "+strconv.Itoa(i)))
	}
}

// queueAtCap is the heap held by 1,000 queued records of 1 KiB each, the workload of spec section 27.
func queueAtCap() uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: "https://ingest.test", Transport: discard{}, FlushAt: 1 << 30, FlushIntervalMs: 3600000,
		HandleSignals: tasalio.Ptr(false), Logger: slog.New(slog.DiscardHandler)})
	ctx := c.EnterScope(context.Background())
	pad := strings.Repeat("x", 230)
	for range 1000 {
		c.Track(ctx, "order_placed", map[string]any{"a": pad, "b": pad, "c": pad, "d": pad})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	c.Close(time.Millisecond)
	return after.HeapAlloc - before.HeapAlloc
}

func BenchmarkQueueAtCap(b *testing.B) {
	for b.Loop() {
		b.ReportMetric(float64(queueAtCap()), "B-held")
	}
}

type connKey struct{}

// sending counts the connections and requests that carry 1,000 events over ten flushes to a real socket.
func sending(tb testing.TB) (conns, requests int) {
	var mu sync.Mutex
	used := map[any]bool{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/v1/config" {
			// The config fetch has a connection of its own (spec section 15): closing it after the answer
			// keeps it out of the count, however its timing falls against the first flush.
			w.Header().Set("Connection", "close")
		}
		if r.URL.Path == "/v1/batch" {
			mu.Lock()
			used[r.Context().Value(connKey{})] = true
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		io.WriteString(w, "{}")
	}))
	srv.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context { return context.WithValue(ctx, connKey{}, c) }
	srv.Start()
	defer srv.Close()
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: srv.URL, FlushAt: 1 << 30, FlushIntervalMs: 3600000, HandleSignals: tasalio.Ptr(false), Logger: slog.New(slog.DiscardHandler)})
	defer c.Close(time.Second)
	ctx := c.EnterScope(context.Background())
	for range 10 {
		for range 100 {
			c.Track(ctx, "order_placed", map[string]any{"total_cents": 1480, "plan": "pro"})
		}
		if !c.Flush(5 * time.Second) {
			tb.Fatal("a flush to a healthy ingest failed")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	return len(used), requests
}

func BenchmarkConnections(b *testing.B) {
	for b.Loop() {
		conns, requests := sending(b)
		b.ReportMetric(float64(conns), "conns-opened")
		b.ReportMetric(float64(requests), "requests/1000-events")
	}
}
