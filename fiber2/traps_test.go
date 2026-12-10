package tasaliofiber

import (
	"bytes"
	"errors"
	"io"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	tasalio "github.com/tasalio/go"
)

// The framework traps of spec section 13.1.
func TestFrameworkTraps(t *testing.T) {
	rt := &record{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt, HandleSignals: tasalio.Ptr(false)})
	defer c.Close(0)
	missing, failed := errors.New("no such order"), errors.New("ledger down")
	handled := 0
	app := fiber.New(fiber.Config{StreamRequestBody: true, ErrorHandler: func(f *fiber.Ctx, err error) error {
		handled++
		if errors.Is(err, missing) {
			return f.SendStatus(404)
		}
		return f.SendStatus(500)
	}})
	app.Use(New(c))
	var body []byte
	var streamed bool
	var depths []int
	app.Get("/status", func(*fiber.Ctx) error { return missing })
	app.Get("/once", func(f *fiber.Ctx) error {
		c.CaptureException(f.UserContext(), failed)
		return failed
	})
	app.Post("/body", func(f *fiber.Ctx) error {
		if stream := f.Request().BodyStream(); stream != nil {
			streamed = true
			body, _ = io.ReadAll(stream)
		}
		return nil
	})
	app.Get("/depth", func(*fiber.Ctx) error {
		depths = append(depths, runtime.Callers(0, make([]uintptr, 256)))
		return nil
	})

	status, err := app.Test(httptest.NewRequest("GET", "/status", nil))
	if err != nil {
		t.Fatal(err)
	}
	app.Test(httptest.NewRequest("GET", "/once", nil))
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	if _, err := app.Test(httptest.NewRequest("POST", "/body", bytes.NewReader(payload))); err != nil {
		t.Fatal(err)
	}
	for range 2000 {
		app.Test(httptest.NewRequest("GET", "/depth", nil))
	}
	c.Flush(0)

	spans, errs := rt.sent["/v1/traces"], rt.sent["/v1/errors"]
	if status.StatusCode != 404 || handled != 2 {
		t.Errorf("the app's error handler answered %d after running %d times for two errors", status.StatusCode, handled)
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
	if !streamed || !bytes.Equal(body, payload) {
		t.Errorf("the handler was left %d bytes of a %d byte body to stream (a stream: %v)", len(body), len(payload), streamed)
	}
	if depths[0] != depths[len(depths)-1] {
		t.Errorf("the stack is %d frames deep on request 2,000 and %d on the first", depths[len(depths)-1], depths[0])
	}
}
