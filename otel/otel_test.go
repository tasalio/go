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
	"go.opentelemetry.io/otel/attribute"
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

func TestSpanURLsAreReduced(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent})
	tp := sdktrace.NewTracerProvider()
	Register(tp, c)
	raw := "https://x.test/reset/abcdef0123456789abcdef?token=secret123&card=4111111111111111"
	_, span := tp.Tracer("test").Start(c.ScopeFromRequest(httptest.NewRequest("GET", "/", nil)), "GET")
	span.SetAttributes(attribute.String("url.full", raw), attribute.String("http.url", raw), attribute.String("url.path", "/reset/abcdef0123456789abcdef"),
		attribute.String("http.target", "/reset/abcdef0123456789abcdef?token=secret123"), attribute.String("url.query", "token=secret123&card=4111111111111111"))
	span.End()
	c.Flush(0)
	got := sent["/v1/traces"]
	for _, want := range []string{
		`{"key":"url.full","value":{"stringValue":"https://x.test/reset/*"}}`, `{"key":"http.url","value":{"stringValue":"https://x.test/reset/*"}}`,
		`{"key":"url.path","value":{"stringValue":"/reset/*"}}`, `{"key":"http.target","value":{"stringValue":"/reset/*"}}`,
		`{"key":"url.query","value":{"stringValue":"token=[Filtered]\u0026card=[Filtered]"}}`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %s in %s", want, got)
		}
	}
	for _, secret := range []string{"abcdef0123456789abcdef", "secret123", "4111111111111111"} {
		if strings.Contains(got, secret) {
			t.Errorf("%s was sent: %s", secret, got)
		}
	}
}
