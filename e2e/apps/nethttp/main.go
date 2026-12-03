// An app on net/http's ServeMux, or Chi with ROUTER=chi, sending all four products to Tasalio.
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

	"github.com/go-chi/chi/v5"
	tasalio "github.com/tasalio/go"
)

func order(w http.ResponseWriter, r *http.Request, id string) {
	ctx := r.Context()
	tasalio.Identify(ctx, "e2e-user", map[string]any{"plan": "pro"}, nil)
	tasalio.Track(ctx, "order_viewed", map[string]any{"order": id})
	slog.InfoContext(ctx, "loading order", "order", id)
	tasalio.StartSpan(ctx, "load order", func(ctx context.Context) error {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+r.Host+"/ping", nil)
		res, err := client.Do(req)
		if err == nil {
			res.Body.Close()
		}
		return err
	})
	slog.ErrorContext(ctx, "charge failed", "err", errors.New("card declined"))
	w.Write([]byte("ok"))
}

func boom(http.ResponseWriter, *http.Request)     { panic("kaboom") }
func ping(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("pong")) }

var client = &http.Client{Transport: tasalio.RoundTripper(nil)}

func main() {
	tasalio.Init(tasalio.Options{Service: "e2e-nethttp", Release: "e2e", TracePropagationTargets: []string{"127.0.0.1"}})
	slog.SetDefault(slog.New(tasalio.SlogHandler(slog.NewTextHandler(os.Stderr, nil))))

	var app http.Handler
	if os.Getenv("ROUTER") == "chi" {
		r := chi.NewRouter()
		r.Use(tasalio.Middleware)
		r.Get("/orders/{id}", func(w http.ResponseWriter, r *http.Request) { order(w, r, chi.URLParam(r, "id")) })
		r.Get("/boom", boom)
		r.Get("/ping", ping)
		app = r
	} else {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) { order(w, r, r.PathValue("id")) })
		mux.HandleFunc("GET /boom", boom)
		mux.HandleFunc("GET /ping", ping)
		app = tasalio.Middleware(mux)
	}
	server := httptest.NewServer(app)
	server.Config.ErrorLog = log.New(os.Stderr, "", 0)
	defer server.Close()

	req, _ := http.NewRequest("GET", server.URL+"/orders/42", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("baggage", "tasalio.device_id=e2e-device,tasalio.session_id=e2e-session")
	for _, r := range []*http.Request{req, must(http.NewRequest("GET", server.URL+"/boom", nil))} {
		if res, err := http.DefaultClient.Do(r); err == nil {
			res.Body.Close()
		}
	}
	tasalio.WithHeartbeat(context.Background(), "e2e-token", func(context.Context) error { return nil })
	if !tasalio.Close(5 * time.Second) {
		log.Fatal("close did not deliver everything")
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
