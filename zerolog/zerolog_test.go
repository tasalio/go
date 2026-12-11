package tasaliozerolog

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	tasalio "github.com/tasalio/go"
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

func TestWriter(t *testing.T) {
	sends(t, func(c *tasalio.Client) {
		log := zerolog.New(Writer(c))
		log.Debug().Msg("debug skipped")
		log.Error().Err(errors.New("card declined")).Int("cents", 500).Msg("charge failed")
	})
}

func TestLevelOffSendsNoLogs(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, LogLevel: tasalio.LevelOff})
	log := zerolog.New(Writer(c))
	log.Error().Msg("charge failed")
	c.Flush(0)
	if sent["/v1/logs"] != "" {
		t.Errorf("LogLevel off sent %s", sent["/v1/logs"])
	}
}

// zerolog's Fatal closes the writer when it is an io.Closer, then exits.
func TestClosingTheWriterSendsWhatAFatalQueued(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, FlushIntervalMs: 600000})
	defer c.Close(0)
	w := Writer(c)
	log := zerolog.New(w)
	log.WithLevel(zerolog.FatalLevel).Msg("ledger gone")
	closer, ok := w.(io.Closer)
	if !ok {
		t.Fatal("the writer is no io.Closer, so zerolog's Fatal exits without sending")
	}
	closer.Close()
	if !strings.Contains(sent["/v1/logs"], "ledger gone") {
		t.Errorf("the fatal line was not sent: %s", sent["/v1/logs"])
	}
}

func TestAHookedLineBelongsToItsRequest(t *testing.T) {
	sent := record{}
	c := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent})
	req := httptest.NewRequest("GET", "/orders", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("baggage", "tasalio.device_id=d_7,tasalio.session_id=s_7")
	ctx := c.ScopeFromRequest(req)
	c.SetUser(ctx, "u_7")
	span := strings.Split(c.Inject(ctx)["traceparent"], "-")[2]
	log := zerolog.New(Writer(c)).Hook(Hook(c))
	log.Error().Ctx(ctx).Err(errors.New("card declined")).Msg("charge failed")
	c.Flush(0)
	for _, want := range []string{`"traceId":"4bf92f3577b34da6a3ce929d0e0e4736"`, `"spanId":"` + span + `"`, "u_7", "d_7", "s_7"} {
		if !strings.Contains(sent["/v1/logs"], want) {
			t.Errorf("the log lacks %s: %s", want, sent["/v1/logs"])
		}
	}
	for _, want := range []string{"4bf92f3577b34da6a3ce929d0e0e4736", "u_7", "d_7"} {
		if !strings.Contains(sent["/v1/errors"], want) {
			t.Errorf("the error lacks %s: %s", want, sent["/v1/errors"])
		}
	}
}
