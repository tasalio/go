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
	"os"
	"time"

	tasalio "github.com/tasalio/go"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := tasalio.New(tasalio.Options{Debug: true, Logger: log, Service: "tasalio-verify"})
	ctx := c.EnterScope(context.Background())
	c.CaptureException(ctx, errors.New("tasalio verify: a test error"))
	c.Track(ctx, "tasalio_verify", nil)
	c.Logger().InfoContext(ctx, "tasalio verify: a test log")
	c.StartSpan(ctx, "tasalio verify", func(context.Context) error { return nil })
	if token := os.Getenv("TASALIO_HEARTBEAT"); token != "" {
		c.CheckIn(ctx, token, "ok", "")
	}
	if !c.Close(15 * time.Second) {
		fmt.Println("FAILED: not everything was accepted; the lines above say why")
		os.Exit(1)
	}
	fmt.Println("OK: the error, event, log and span were accepted")
}
