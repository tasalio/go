package tasalioecho

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	tasalio "github.com/tasalio/go"
)

type record map[string][]byte

func (r record) RoundTrip(req *http.Request) (*http.Response, error) {
	var body io.Reader = req.Body
	if body != nil && req.Header.Get("Content-Encoding") == "gzip" {
		body, _ = gzip.NewReader(req.Body)
	}
	if body != nil {
		r[req.URL.Path], _ = io.ReadAll(body)
	}
	return &http.Response{StatusCode: 202, Body: io.NopCloser(bytes.NewReader([]byte("{}"))), Header: http.Header{}}, nil
}

func TestRouteSpanAndReturnedError(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent})
	e := echo.New()
	e.Use(New(c))
	e.GET("/orders/:id", func(*echo.Context) error { return errors.New("db down") })
	e.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/orders/7", nil))
	c.Flush(0)
	var errs struct{ Errors []map[string]any }
	json.Unmarshal(sent["/v1/errors"], &errs)
	if len(errs.Errors) != 1 || errs.Errors[0]["mechanism"].(map[string]any)["type"] != "framework" {
		t.Errorf("the returned error was not reported: %s", sent["/v1/errors"])
	}
	if !strings.Contains(string(sent["/v1/traces"]), `"name":"GET /orders/:id"`) || !strings.Contains(string(sent["/v1/traces"]), `"code":2`) {
		t.Errorf("no failed span for the route: %s", sent["/v1/traces"])
	}
}
