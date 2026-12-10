package tasaliozerolog

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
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
