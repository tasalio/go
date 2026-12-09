// Command verify sends a test error, event, log, span and heartbeat with TASALIO_KEY and TASALIO_HOST,
// and prints what the server answered for each:
//
//	TASALIO_KEY=tsl_sk_… go run github.com/tasalio/go/cmd/verify
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	tasalio "github.com/tasalio/go"
	"github.com/tasalio/go/internal/selftest"
)

// accepted records the paths the server answered with a 2xx: a client with no key, or one switched
// off, closes cleanly without sending anything.
type accepted struct {
	sync.Mutex
	paths map[string]bool
}

func (a *accepted) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && res.StatusCode < 300 {
		a.Lock()
		a.paths[r.URL.Path] = true
		a.Unlock()
	}
	return res, err
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sent := &accepted{paths: map[string]bool{}}
	c := tasalio.New(tasalio.Options{Debug: true, Logger: log, Service: "tasalio-verify", Transport: sent})
	ctx := selftest.Context(context.Background())
	c.CaptureException(ctx, errors.New("tasalio verify: a test error"))
	c.Track(ctx, "tasalio_verify", nil)
	c.Logger().InfoContext(ctx, "tasalio verify: a test log")
	c.StartSpan(ctx, "tasalio verify", func(context.Context) error { return nil })
	if token := os.Getenv("TASALIO_HEARTBEAT"); token != "" {
		c.CheckIn(ctx, token, "ok", "")
	}
	ok := c.Close(15 * time.Second)
	var missing []string
	for _, signal := range [][2]string{{"error", "/v1/errors"}, {"event", "/v1/batch"}, {"log", "/v1/logs"}, {"span", "/v1/traces"}} {
		if !sent.paths[signal[1]] {
			missing = append(missing, signal[0])
		}
	}
	switch {
	case !ok:
		fmt.Println("FAILED: not everything was accepted; the lines above say why")
	case len(missing) == 4:
		why := "the lines above say why"
		if enabled, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("TASALIO_ENABLED"))); err == nil && !enabled {
			why = "Tasalio is switched off (TASALIO_ENABLED is false)"
		} else if strings.TrimSpace(os.Getenv("TASALIO_KEY")) == "" {
			why = "the key is missing, set TASALIO_KEY"
		}
		fmt.Println("FAILED: nothing was sent:", why)
	case len(missing) > 0:
		fmt.Printf("FAILED: not sent: %s; the lines above say why\n", strings.Join(missing, ", "))
	default:
		fmt.Println("OK: the error, event, log and span were accepted")
		return
	}
	os.Exit(1)
}
