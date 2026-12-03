// Package tasaliofiber connects Fiber v2 to Tasalio with one line: app.Use(tasaliofiber.New()).
// Fiber v3 is github.com/tasalio/go/fiber.
package tasaliofiber

import (
	"errors"
	"net/http"

	"github.com/gofiber/fiber/v2"
	tasalio "github.com/tasalio/go"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

// New returns Fiber middleware that gives each request a fresh scope from its headers and cookies,
// a SERVER span named by its route, reports a panic before Fiber's recover middleware sees it, and
// reports an error a handler returns when it becomes a 5xx. Handlers reach the scope through
// c.UserContext(). Without a client it uses tasalio.Default().
func New(client ...*tasalio.Client) fiber.Handler {
	return func(f *fiber.Ctx) (err error) {
		c := tasalio.Default()
		if len(client) > 0 && client[0] != nil {
			c = client[0]
		}
		r := &http.Request{}
		if fasthttpadaptor.ConvertRequest(f.Context(), r, true) != nil {
			return f.Next()
		}
		r = r.WithContext(f.UserContext())
		c.Serve(r, func() string { return f.Route().Path }, func(r *http.Request) int {
			f.SetUserContext(r.Context())
			err = f.Next()
			status := f.Response().StatusCode()
			if err != nil {
				status = http.StatusInternalServerError
				var fe *fiber.Error
				if errors.As(err, &fe) {
					status = fe.Code
				}
				if status >= 500 {
					c.CaptureException(r.Context(), err, tasalio.Call{Mechanism: "framework"})
				}
			}
			return status
		})
		return err
	}
}
