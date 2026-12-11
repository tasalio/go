// Package tasaliozerolog sends zerolog logs to Tasalio:
// zerolog.New(zerolog.MultiLevelWriter(os.Stderr, tasaliozerolog.Writer())).Hook(tasaliozerolog.Hook()).
package tasaliozerolog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/rs/zerolog"
	tasalio "github.com/tasalio/go"
	"github.com/tasalio/go/internal/logscope"
)

// Writer sends records at the client's LogLevel (default Info) and above to Tasalio as logs; an error-level record with an
// "error" field is also sent as an error. A line with the fields Hook adds belongs to their trace and
// person. Without a client it uses tasalio.Default().
func Writer(client ...*tasalio.Client) zerolog.LevelWriter {
	if len(client) > 0 && client[0] != nil {
		return writer{client[0].SlogHandler(nil), client[0]}
	}
	return writer{tasalio.SlogHandler(nil), nil}
}

// Hook adds the trace and identity of a line's context, given with Ctx(ctx), as the fields
// trace_id, span_id, user.id, device.id and session.id: zerolog shows a context to hooks only.
func Hook(client ...*tasalio.Client) zerolog.Hook {
	if len(client) > 0 && client[0] != nil {
		return hook{client[0]}
	}
	return hook{}
}

type hook struct{ c *tasalio.Client }

func (h hook) Run(e *zerolog.Event, _ zerolog.Level, _ string) {
	c, ctx := or(h.c), e.GetCtx()
	ids := strings.Split(c.Inject(ctx)["traceparent"], "-")
	if len(ids) != 4 {
		return
	}
	e.Str("trace_id", ids[1]).Str("span_id", ids[2])
	user, device, session := c.Identity(ctx)
	for k, v := range map[string]string{"user.id": user, "device.id": device, "session.id": session} {
		if v != "" {
			e.Str(k, v)
		}
	}
}

func or(c *tasalio.Client) *tasalio.Client {
	if c != nil {
		return c
	}
	return tasalio.Default()
}

type writer struct {
	h slog.Handler
	c *tasalio.Client
}

// Close sends what is queued: zerolog closes its writer before a Fatal record exits the process.
func (w writer) Close() error {
	or(w.c).Flush(2 * time.Second)
	return nil
}

var _ io.Writer = writer{}

func (w writer) Write(p []byte) (int, error) { return w.WriteLevel(zerolog.NoLevel, p) }

func (w writer) WriteLevel(l zerolog.Level, p []byte) (int, error) {
	var m map[string]any
	if json.Unmarshal(p, &m) != nil {
		return len(p), nil
	}
	if l == zerolog.NoLevel {
		l, _ = zerolog.ParseLevel(fmt.Sprint(m[zerolog.LevelFieldName]))
	}
	if l == zerolog.NoLevel || l == zerolog.Disabled || l < zerolog.DebugLevel {
		return len(p), nil
	}
	level := slog.Level(min(int(l)-1, 3) * 4)
	if !w.h.Enabled(context.Background(), level) {
		return len(p), nil
	}
	msg, _ := m[zerolog.MessageFieldName].(string)
	at := time.Now()
	if ts, ok := m[zerolog.TimestampFieldName].(string); ok {
		if t, err := time.Parse(zerolog.TimeFieldFormat, ts); err == nil {
			at = t
		}
	}
	text := func(k string) string { v, _ := m[k].(string); return v }
	ctx := context.Background()
	if linked := logscope.FromIDs(or(w.c), ctx, text("trace_id"), text("span_id"), text("user.id"), text("device.id"), text("session.id")); linked != ctx {
		ctx = linked
		delete(m, "trace_id")
		delete(m, "span_id")
	}
	r := slog.NewRecord(at, level, msg, 0)
	for k, v := range m {
		switch k {
		case zerolog.LevelFieldName, zerolog.MessageFieldName, zerolog.TimestampFieldName:
		case zerolog.ErrorFieldName:
			r.AddAttrs(slog.Any(k, errors.New(fmt.Sprint(v))))
		default:
			r.AddAttrs(slog.Any(k, v))
		}
	}
	return len(p), w.h.Handle(ctx, r)
}
