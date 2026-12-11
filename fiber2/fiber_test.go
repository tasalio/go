package tasaliofiber

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/recover"
	tasalio "github.com/tasalio/go"
)

type record struct {
	mu   sync.Mutex
	sent map[string]string
}

func (r *record) RoundTrip(req *http.Request) (*http.Response, error) {
	var body io.Reader = req.Body
	if body != nil && req.Header.Get("Content-Encoding") == "gzip" {
		body, _ = gzip.NewReader(req.Body)
	}
	if body != nil {
		b, _ := io.ReadAll(body)
		r.mu.Lock()
		r.sent[req.URL.Path] += string(b)
		r.mu.Unlock()
	}
	return &http.Response{StatusCode: 202, Body: io.NopCloser(bytes.NewReader([]byte("{}"))), Header: http.Header{}}, nil
}

func TestRouteSpanPanicAndReturnedErrors(t *testing.T) {
	rt := &record{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt})
	app := fiber.New()
	app.Use(recover.New(), New(c))
	app.Get("/orders/:id", func(f *fiber.Ctx) error {
		c.SetUser(f.UserContext(), "42")
		return errors.New("db down")
	})
	app.Get("/missing", func(*fiber.Ctx) error { return fiber.NewError(404, "not reported") })
	app.Get("/boom", func(*fiber.Ctx) error { panic("fiber boom") })
	for path, want := range map[string]int{"/orders/7": 500, "/missing": 404, "/boom": 500} {
		res, err := app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil || res.StatusCode != want {
			t.Errorf("%s answered %v %v, want %d", path, res.StatusCode, err, want)
		}
	}
	c.Flush(0)
	errs, spans := rt.sent["/v1/errors"], rt.sent["/v1/traces"]
	for _, want := range []string{`"value":"db down"`, `"user_id":"42"`, `"type":"framework"`, `"value":"fiber boom"`, `"type":"panic"`} {
		if !strings.Contains(errs, want) {
			t.Errorf("errors lack %s: %s", want, errs)
		}
	}
	if strings.Contains(errs, `"value":"not reported"`) {
		t.Errorf("a 4xx error was reported")
	}
	for _, want := range []string{`"name":"GET /orders/:id"`, `"name":"GET /boom"`, `"code":2`} {
		if !strings.Contains(spans, want) {
			t.Errorf("spans lack %s: %s", want, spans)
		}
	}
}

func TestAPanicIsSentBeforeItLeavesTheMiddleware(t *testing.T) {
	rt := &record{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt, FlushIntervalMs: 600000})
	defer c.Close(0)
	var sentFirst bool
	app := fiber.New()
	app.Use(recover.New(recover.Config{EnableStackTrace: true, StackTraceHandler: func(*fiber.Ctx, any) {
		rt.mu.Lock()
		sentFirst = strings.Contains(rt.sent["/v1/errors"], "unrecovered boom")
		rt.mu.Unlock()
	}}), New(c))
	app.Get("/", func(*fiber.Ctx) error { panic("unrecovered boom") })
	if _, err := app.Test(httptest.NewRequest("GET", "/", nil)); err != nil {
		t.Fatal(err)
	}
	if !sentFirst {
		t.Error("the panic was still queued when it left the middleware; with no recover middleware the process ends there")
	}
}
