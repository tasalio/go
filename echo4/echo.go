// Package tasalioecho connects Echo v4 to Tasalio with one line: e.Use(tasalioecho.New()).
// Echo v5 is github.com/tasalio/go/echo.
package tasalioecho

import (
	"errors"
	"net/http"

	"github.com/labstack/echo/v4"
	tasalio "github.com/tasalio/go"
)

// New returns Echo middleware that gives each request a fresh scope from its headers and cookies,
// a SERVER span named by its route, reports a panic before Echo's recovery sees it, and reports
// an error a handler returns when it becomes a 5xx. Without a client it uses tasalio.Default().
func New(client ...*tasalio.Client) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(e echo.Context) (err error) {
			c := tasalio.Default()
			if len(client) > 0 && client[0] != nil {
				c = client[0]
			}
			c.Serve(e.Request(), e.Path, func(r *http.Request) int {
				e.SetRequest(r)
				err = next(e)
				status := e.Response().Status
				if err != nil {
					status = http.StatusInternalServerError
					var he *echo.HTTPError
					if errors.As(err, &he) {
						status = he.Code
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
}
