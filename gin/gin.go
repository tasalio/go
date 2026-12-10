// Package tasaliogin connects Gin to Tasalio with one line: r.Use(tasaliogin.New()).
package tasaliogin

import (
	"net/http"

	"github.com/gin-gonic/gin"
	tasalio "github.com/tasalio/go"
)

// New returns Gin middleware that gives each request a fresh scope from its headers and cookies,
// a SERVER span named by its route, reports a panic before Gin's recovery sees it, and reports
// the errors a handler attached with c.Error when the response is a 5xx. Without a client it
// uses tasalio.Default().
func New(client ...*tasalio.Client) gin.HandlerFunc {
	return func(g *gin.Context) {
		var c *tasalio.Client
		if len(client) > 0 && client[0] != nil {
			c = client[0]
		} else {
			c = tasalio.Default()
		}
		c.Serve(g.Request, g.FullPath, func(r *http.Request) int {
			g.Request = r
			g.Next()
			status := g.Writer.Status()
			if status >= 500 {
				for _, e := range g.Errors {
					c.CaptureException(r.Context(), e.Err, tasalio.Call{Mechanism: "framework"})
				}
			}
			return status
		})
	}
}
