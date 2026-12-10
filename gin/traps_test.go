package tasaliogin

import (
	"bytes"
	"errors"
	"io"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	tasalio "github.com/tasalio/go"
)

// The framework traps of spec section 13.1.
func TestFrameworkTraps(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rt := &record{sent: map[string]string{}}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: rt, HandleSignals: tasalio.Ptr(false)})
	defer c.Close(0)
	r := gin.New()
	r.Use(gin.Recovery(), New(c))
	failed := errors.New("ledger down")
	var body []byte
	var depths []int
	r.GET("/status", func(g *gin.Context) {
		g.Status(200)
		g.AbortWithStatus(404)
	})
	r.GET("/once", func(g *gin.Context) {
		c.CaptureException(g.Request.Context(), failed)
		g.Error(failed)
		g.Status(500)
	})
	r.POST("/body", func(g *gin.Context) { body, _ = io.ReadAll(g.Request.Body) })
	r.GET("/depth", func(*gin.Context) { depths = append(depths, runtime.Callers(0, make([]uintptr, 256))) })

	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/status", nil))
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/once", nil))
	sent := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/body", bytes.NewReader(sent)))
	for range 2000 {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/depth", nil))
	}
	c.Flush(0)

	if spans := rt.sent["/v1/traces"]; !strings.Contains(spans, `"name":"GET /status"`) || strings.Count(spans, `"key":"http.response.status_code","value":{"intValue":"404"}`) != 1 {
		t.Errorf("the span lacks the final status, 404: %s", spans)
	}
	if n := strings.Count(rt.sent["/v1/errors"], `"value":"ledger down"`); n != 1 {
		t.Errorf("one failure the handler and the adapter both saw was sent %d times", n)
	}
	if !bytes.Equal(body, sent) {
		t.Errorf("the handler read %d bytes of a %d byte body", len(body), len(sent))
	}
	if depths[0] != depths[len(depths)-1] {
		t.Errorf("the stack is %d frames deep on request 2,000 and %d on the first", depths[len(depths)-1], depths[0])
	}
}
