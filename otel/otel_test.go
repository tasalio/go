package tasaliootel

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	tasalio "github.com/tasalio/go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type record map[string]string

func (r record) RoundTrip(req *http.Request) (*http.Response, error) {
	var body io.Reader = req.Body
	if body != nil && req.Header.Get("Content-Encoding") == "gzip" {
		body, _ = gzip.NewReader(req.Body)
	}
	if body != nil {
		b, _ := io.ReadAll(body)
		r[req.URL.Path] += string(b)
	}
	return &http.Response{StatusCode: 202, Body: io.NopCloser(bytes.NewReader([]byte("{}"))), Header: http.Header{}}, nil
}

func TestSpansCarryIdentityAndErrorsTheirTrace(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent})
	tp := sdktrace.NewTracerProvider()
	Register(tp, c)
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("baggage", "tasalio.device_id=d-1")
	ctx := c.ScopeFromRequest(req)
	c.SetUser(ctx, "u-1")
	ctx, span := tp.Tracer("test").Start(ctx, "work")
	c.CaptureException(ctx, errors.New("boom"))
	span.End()
	c.Flush(0)
	trace := span.SpanContext().TraceID().String()
	if !strings.Contains(sent["/v1/traces"], `"name":"work"`) || !strings.Contains(sent["/v1/traces"], `{"key":"device.id","value":{"stringValue":"d-1"}}`) || !strings.Contains(sent["/v1/traces"], `"user.id"`) {
		t.Errorf("span without identity: %s", sent["/v1/traces"])
	}
	if !strings.Contains(sent["/v1/errors"], `"trace_id":"`+trace+`"`) {
		t.Errorf("error not on the OTel trace %s: %s", trace, sent["/v1/errors"])
	}
}
