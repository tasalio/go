// Package tasaliofiber connects Fiber v2 to Tasalio with one line: app.Use(tasaliofiber.New()).
// Fiber v3 is github.com/tasalio/go/fiber.
package tasaliofiber

import (
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
	tasalio "github.com/tasalio/go"
)

// New returns Fiber middleware that gives each request a fresh scope from its headers and cookies,
// a SERVER span named by its route, reports a panic before Fiber's recover middleware sees it, and
// reports an error a handler returns when it becomes a 5xx. The app's ErrorHandler answers a returned
// error inside this middleware, as it does inside Fiber's own logger, so the span and the report follow
// the status it chose. The request body is never touched. Handlers reach the scope through
// c.UserContext(). Without a client it uses tasalio.Default().
func New(client ...*tasalio.Client) fiber.Handler {
	return func(f *fiber.Ctx) error {
		var c *tasalio.Client
		if len(client) > 0 && client[0] != nil {
			c = client[0]
		} else {
			c = tasalio.Default()
		}
		defer func() {
			// fasthttp recovers no panic: without Fiber's recover middleware the process ends, so the report goes first.
			if p := recover(); p != nil {
				c.Flush(2 * time.Second)
				panic(p)
			}
		}()
		// Fiber's strings live in a buffer the next request reuses, so what the scope keeps is copied.
		r := &http.Request{Method: strings.Clone(f.Method()), Host: string(f.Context().Host()), URL: &url.URL{Path: strings.Clone(f.Path())}, Header: http.Header{}}
		for name, values := range f.GetReqHeaders() {
			for _, value := range values {
				r.Header.Add(strings.Clone(name), strings.Clone(value))
			}
		}
		c.Serve(r.WithContext(f.UserContext()), func() string { return f.Route().Path }, func(r *http.Request) int {
			f.SetUserContext(r.Context())
			failure := f.Next()
			if failure != nil && f.App().ErrorHandler(f, failure) != nil {
				_ = f.SendStatus(http.StatusInternalServerError)
			}
			status := f.Response().StatusCode()
			if failure != nil && status >= 500 {
				c.CaptureException(r.Context(), failure, tasalio.Call{Mechanism: "framework"})
			}
			return status
		})
		return nil
	}
}
