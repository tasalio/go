package tasaliozap

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	tasalio "github.com/tasalio/go"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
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

func sends(t *testing.T, log func(c *tasalio.Client)) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent})
	log(c)
	c.Flush(0)
	if !strings.Contains(sent["/v1/logs"], "charge failed") || strings.Contains(sent["/v1/logs"], "debug skipped") {
		t.Errorf("logs: %s", sent["/v1/logs"])
	}
	if !strings.Contains(sent["/v1/errors"], "card declined") || !strings.Contains(sent["/v1/errors"], `"type":"logger"`) {
		t.Errorf("errors: %s", sent["/v1/errors"])
	}
}

func TestCore(t *testing.T) {
	sends(t, func(c *tasalio.Client) {
		log := zap.New(Core(c))
		log.Debug("debug skipped")
		log.Error("charge failed", zap.Error(errors.New("card declined")), zap.Int("cents", 500))
	})
}

func TestLevelOffSendsNoLogs(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, LogLevel: tasalio.LevelOff})
	zap.New(Core(c)).Error("charge failed")
	c.Flush(0)
	if sent["/v1/logs"] != "" {
		t.Errorf("LogLevel off sent %s", sent["/v1/logs"])
	}
}

func TestFatalIsSentBeforeZapExits(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, FlushIntervalMs: 600000})
	defer c.Close(0)
	done := make(chan struct{})
	go func() {
		defer close(done)
		zap.New(Core(c), zap.WithFatalHook(zapcore.WriteThenGoexit)).Fatal("ledger gone")
	}()
	<-done
	if !strings.Contains(sent["/v1/logs"], "ledger gone") {
		t.Errorf("the fatal line was not sent before exit: %s", sent["/v1/logs"])
	}
}

type hang struct{}

func (hang) RoundTrip(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestSyncNeverWaitsTheRequestTimeout(t *testing.T) {
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: hang{}, FlushIntervalMs: 600000, HandleSignals: tasalio.Ptr(false)})
	defer c.Close(time.Millisecond)
	log := zap.New(Core(c))
	log.Info("queued")
	began := time.Now()
	log.Sync()
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("Sync took %v against an ingest that never answers", took)
	}
}
