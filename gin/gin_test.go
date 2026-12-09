package tasaliogin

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

	"github.com/gin-gonic/gin"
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

func TestRouteSpanPanicAndHandlerErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rt := &record{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt})
	r := gin.New()
	r.Use(gin.Recovery(), New(c))
	r.GET("/orders/:id", func(g *gin.Context) {
		c.SetUser(g.Request.Context(), "42")
		g.Error(errors.New("db down"))
		g.Status(503)
	})
	r.GET("/missing", func(g *gin.Context) { g.Error(errors.New("not reported")); g.Status(404) })
	r.GET("/boom", func(*gin.Context) { panic("gin boom") })
	for path, want := range map[string]int{"/orders/7": 503, "/missing": 404, "/boom": 500} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Errorf("%s answered %d, want %d", path, w.Code, want)
		}
	}
	c.Flush(0)
	errs, spans := rt.sent["/v1/errors"], rt.sent["/v1/traces"]
	for _, want := range []string{`"value":"db down"`, `"user_id":"42"`, `"type":"framework"`, `"value":"gin boom"`, `"type":"panic"`} {
		if !strings.Contains(errs, want) {
			t.Errorf("errors lack %s: %s", want, errs)
		}
	}
	if strings.Contains(errs, `"value":"not reported"`) {
		t.Errorf("a 4xx handler error was reported")
	}
	for _, want := range []string{`"name":"GET /orders/:id"`, `"name":"GET /boom"`, `"key":"url.path","value":{"stringValue":"/orders/:id"}`} {
		if !strings.Contains(spans, want) {
			t.Errorf("spans lack %s: %s", want, spans)
		}
	}
}
