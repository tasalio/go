// A Gin app sending all four products to Tasalio.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	tasalio "github.com/tasalio/go"
	tasaliogin "github.com/tasalio/go/gin"
)

var client = &http.Client{Transport: tasalio.RoundTripper(nil)}

func main() {
	tasalio.Init(tasalio.Options{Service: "e2e-gin", Release: "e2e", TracePropagationTargets: []string{"127.0.0.1"}})
	slog.SetDefault(slog.New(tasalio.SlogHandler(slog.NewTextHandler(os.Stderr, nil))))
	gin.SetMode(gin.ReleaseMode)

	r := gin.New()
	r.Use(gin.Recovery(), tasaliogin.New())
	r.GET("/orders/:id", func(g *gin.Context) {
		ctx := g.Request.Context()
		tasalio.Identify(ctx, "e2e-user", map[string]any{"plan": "pro"}, nil)
		tasalio.Track(ctx, "order_viewed", map[string]any{"order": g.Param("id")})
		slog.InfoContext(ctx, "loading order", "order", g.Param("id"))
		tasalio.StartSpan(ctx, "load order", func(ctx context.Context) error {
			req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+g.Request.Host+"/ping", nil)
			res, err := client.Do(req)
			if err == nil {
				res.Body.Close()
			}
			return err
		})
		slog.ErrorContext(ctx, "charge failed", "err", errors.New("card declined"))
		g.String(200, "ok")
	})
	r.GET("/boom", func(*gin.Context) { panic("kaboom") })
	r.GET("/ping", func(g *gin.Context) { g.String(200, "pong") })
	server := httptest.NewServer(r)
	defer server.Close()

	req, _ := http.NewRequest("GET", server.URL+"/orders/42", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("baggage", "tasalio.device_id=e2e-device,tasalio.session_id=e2e-session")
	boom, _ := http.NewRequest("GET", server.URL+"/boom", nil)
	for _, r := range []*http.Request{req, boom} {
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			log.Fatal(err)
		}
		res.Body.Close()
	}
	tasalio.WithHeartbeat(context.Background(), "e2e-token", func(context.Context) error { return nil })
	if !tasalio.Close(5 * time.Second) {
		log.Fatal("close did not deliver everything")
	}
}
