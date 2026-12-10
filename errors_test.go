package tasalio_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tasalio/go"
)

type capture struct{ bodies []map[string]any }

func (c *capture) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil && r.URL.Path == "/v1/errors" {
		var m map[string]any
		var body io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			body, _ = gzip.NewReader(r.Body)
		}
		b, _ := io.ReadAll(body)
		json.Unmarshal(b, &m)
		c.bodies = append(c.bodies, m)
	}
	return &http.Response{StatusCode: 202, Body: io.NopCloser(bytes.NewReader([]byte("{}"))), Header: http.Header{}}, nil
}

func sent(t *testing.T, fn func(*tasalio.Client)) []any {
	rt := &capture{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt})
	fn(c)
	c.Flush(0)
	if len(rt.bodies) != 1 {
		t.Fatalf("%d error requests", len(rt.bodies))
	}
	return rt.bodies[0]["errors"].([]any)[0].(map[string]any)["exceptions"].([]any)
}

type stacked struct{ pcs []uintptr }

func (stacked) Error() string        { return "carries its own stack" }
func (s stacked) Callers() []uintptr { return s.pcs }

func origin() stacked {
	pcs := make([]uintptr, 32)
	return stacked{pcs[:runtime.Callers(1, pcs)]}
}

func TestOwnStackWins(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", origin())
	exs := sent(t, func(c *tasalio.Client) { c.CaptureException(context.Background(), err) })
	inner := exs[1].(map[string]any)["stack"].([]any)
	if !strings.Contains(fmt.Sprint(inner[len(inner)-1]), "origin") {
		t.Errorf("the error's own stack was not used: %v", inner)
	}
}

func TestChainAndCallSiteStack(t *testing.T) {
	root := errors.New("disk full")
	err := fmt.Errorf("save order: %w", errors.Join(fmt.Errorf("write cache: %w", root), errors.New("second")))
	exs := sent(t, func(c *tasalio.Client) { c.CaptureException(context.Background(), err) })
	var values []string
	for _, e := range exs {
		values = append(values, e.(map[string]any)["value"].(string))
	}
	want := []string{"save order: write cache: disk full\nsecond", "write cache: disk full\nsecond", "write cache: disk full", "disk full", "second"}
	if fmt.Sprint(values) != fmt.Sprint(want) {
		t.Errorf("chain %q, want %q", values, want)
	}
	frames := exs[0].(map[string]any)["stack"].([]any)
	last := frames[len(frames)-1].(map[string]any)
	if !strings.HasPrefix(last["function"].(string), "TestChainAndCallSiteStack") || last["in_app"] != true || !strings.Contains(fmt.Sprint(last["context_line"]), "CaptureException") {
		t.Errorf("crash frame %v is not the call site", last)
	}
	if _, ok := exs[1].(map[string]any)["stack"]; ok {
		t.Errorf("a wrapped error without a stack of its own got one")
	}
}

func TestPanicIsReportedAndPassedOn(t *testing.T) {
	exs := sent(t, func(c *tasalio.Client) {
		defer func() {
			if p := recover(); p != "boom" {
				t.Errorf("recovered %v, want the original panic", p)
			}
		}()
		defer c.Recover(context.Background())
		var m map[string]int
		if len(m) == 0 {
			panic("boom")
		}
	})
	ex := exs[0].(map[string]any)
	frames := ex["stack"].([]any)
	if ex["value"] != "boom" || !strings.Contains(fmt.Sprint(frames[len(frames)-1]), "TestPanicIsReportedAndPassedOn") {
		t.Errorf("panic not reported at its site: %v", ex)
	}
}

type agents struct {
	mu   sync.Mutex
	seen map[string]string
}

func (a *agents) RoundTrip(r *http.Request) (*http.Response, error) {
	a.mu.Lock()
	a.seen[r.URL.Path] = r.Header.Get("User-Agent") + " | " + r.Header.Get("Authorization")
	a.mu.Unlock()
	return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
}

func TestEveryRequestNamesTheSDKAndOnlyIngestRequestsCarryTheKeyAsABearerToken(t *testing.T) {
	rt := &agents{seen: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt})
	ctx := context.Background()
	c.CaptureException(ctx, errors.New("boom"))
	c.Track(ctx, "signed_up", nil)
	c.Logger().Info("hello")
	c.StartSpan(ctx, "work", func(context.Context) error { return nil })
	token := "0123456789abcdef0123456789abcdef"
	c.CheckIn(ctx, "nightly", "ok")
	c.CheckIn(ctx, token, "ok")
	c.Close(5 * time.Second)
	for _, path := range []string{"/v1/config", "/v1/errors", "/v1/batch", "/v1/logs", "/v1/traces", "/v1/check-ins", "/v1/check-ins/" + token} {
		want := "tasalio-go/" + tasalio.Version + " | Bearer tsl_sk_x"
		if path == "/v1/check-ins/"+token {
			want = "tasalio-go/" + tasalio.Version + " | "
		}
		if got, ok := rt.seen[path]; !ok || got != want {
			t.Errorf("%s: User-Agent | key %q, sent %v", path, got, ok)
		}
	}
}
