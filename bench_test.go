package tasalio_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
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

func benchClient(b *testing.B) *tasalio.Client {
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: "https://ingest.test", Transport: discard{}, FlushIntervalMs: 3600000,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	b.Cleanup(func() { c.Close(time.Second) })
	return c
}

func BenchmarkMiddleware(b *testing.B) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	for name, h := range map[string]http.Handler{"without": ok, "with": benchClient(b).Middleware(ok)} {
		b.Run(name, func(b *testing.B) {
			r := httptest.NewRequest("GET", "/orders/7", nil)
			b.ReportAllocs()
			for b.Loop() {
				h.ServeHTTP(httptest.NewRecorder(), r)
			}
		})
	}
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

// BenchmarkQueueAtCap reports the heap the queue holds when every lane is full of 1 KB records.
func BenchmarkQueueAtCap(b *testing.B) {
	for b.Loop() {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		c := tasalio.New(tasalio.Options{Key: "tsl_sk_test", Host: "https://ingest.test", Transport: discard{}, FlushAt: 1 << 30, FlushIntervalMs: 3600000,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
		ctx := c.EnterScope(context.Background())
		log := slog.New(c.SlogHandler(nil))
		pad := strings.Repeat("x", 1000)
		for range 1000 {
			c.Track(ctx, "e", map[string]any{"pad": pad})
			log.InfoContext(ctx, pad)
			c.StartSpan(ctx, pad, func(context.Context) error { return nil })
		}
		for range 50 {
			c.CaptureException(ctx, errors.New(pad+time.Now().String()))
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/(1<<20), "MB-held")
		c.Close(time.Millisecond)
	}
}
