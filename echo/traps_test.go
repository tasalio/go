package tasalioecho

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/labstack/echo/v5"
	tasalio "github.com/tasalio/go"
)

// sink keeps every body sent to each path.
type sink struct {
	mu   sync.Mutex
	sent map[string]string
}

func (s *sink) RoundTrip(req *http.Request) (*http.Response, error) {
	body := record{}
	res, err := body.RoundTrip(req)
	s.mu.Lock()
	s.sent[req.URL.Path] += string(body[req.URL.Path])
	s.mu.Unlock()
	return res, err
}

// The framework traps of spec section 13.1.
func TestFrameworkTraps(t *testing.T) {
	sent := &sink{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, HandleSignals: tasalio.Ptr(false)})
	defer c.Close(0)
	e := echo.New()
	e.Use(New(c))
	missing, failed := errors.New("no such order"), errors.New("ledger down")
	handled := 0
	e.HTTPErrorHandler = func(ctx *echo.Context, err error) {
		handled++
		if errors.Is(err, missing) {
			ctx.NoContent(404)
			return
		}
		ctx.NoContent(500)
	}
	var body []byte
	var depths []int
	e.GET("/status", func(*echo.Context) error { return missing })
	e.GET("/once", func(ctx *echo.Context) error {
		c.CaptureException(ctx.Request().Context(), failed)
		return failed
	})
	e.POST("/body", func(ctx *echo.Context) error {
		body, _ = io.ReadAll(ctx.Request().Body)
		return nil
	})
	e.GET("/depth", func(*echo.Context) error {
		depths = append(depths, runtime.Callers(0, make([]uintptr, 256)))
		return nil
	})

	status := httptest.NewRecorder()
	e.ServeHTTP(status, httptest.NewRequest("GET", "/status", nil))
	e.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/once", nil))
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	e.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/body", bytes.NewReader(payload)))
	for range 2000 {
		e.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/depth", nil))
	}
	c.Flush(0)

	spans, errs := sent.sent["/v1/traces"], sent.sent["/v1/errors"]
	if status.Code != 404 || handled != 2 {
		t.Errorf("the app's error handler answered %d after running %d times for two errors", status.Code, handled)
	}
	if !strings.Contains(spans, `"name":"GET /status"`) || strings.Count(spans, `"key":"http.response.status_code","value":{"intValue":"404"}`) != 1 {
		t.Errorf("the span lacks the status the app's error handler chose, 404: %s", spans)
	}
	if strings.Contains(errs, "no such order") {
		t.Error("an error the app answered with a 404 was reported")
	}
	if n := strings.Count(errs, `"value":"ledger down"`); n != 1 {
		t.Errorf("one failure the handler and the adapter both saw was sent %d times", n)
	}
	if !bytes.Equal(body, payload) {
		t.Errorf("the handler read %d bytes of a %d byte body", len(body), len(payload))
	}
	if depths[0] != depths[len(depths)-1] {
		t.Errorf("the stack is %d frames deep on request 2,000 and %d on the first", depths[len(depths)-1], depths[0])
	}
}
