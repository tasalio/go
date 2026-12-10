// Package tasalioecho connects Echo v5 to Tasalio with one line: e.Use(tasalioecho.New()).
// Echo v4 is github.com/tasalio/go/echo4.
package tasalioecho

import (
	"net/http"

	"github.com/labstack/echo/v5"
	tasalio "github.com/tasalio/go"
)

// New returns Echo middleware that gives each request a fresh scope from its headers and cookies,
// a SERVER span named by its route, reports a panic before Echo's recovery sees it, and reports
// an error a handler returns when it becomes a 5xx. The app's HTTPErrorHandler answers a returned
// error inside this middleware, as it does inside Echo's own request logger, so the span and the
// report follow the status it chose. Without a client it uses tasalio.Default().
func New(client ...*tasalio.Client) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(e *echo.Context) error {
			var c *tasalio.Client
			if len(client) > 0 && client[0] != nil {
				c = client[0]
			} else {
				c = tasalio.Default()
			}
			c.Serve(e.Request(), e.Path, func(r *http.Request) int {
				e.SetRequest(r)
				failure := next(e)
				if failure != nil {
					e.Echo().HTTPErrorHandler(e, failure)
				}
				status := http.StatusOK
				if res, uerr := echo.UnwrapResponse(e.Response()); uerr == nil && res.Status != 0 {
					status = res.Status
				}
				if failure != nil && status >= 500 {
					c.CaptureException(r.Context(), failure, tasalio.Call{Mechanism: "framework"})
				}
				return status
			})
			return nil
		}
	}
}
