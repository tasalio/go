// Package tasaliozap sends zap logs to Tasalio: zap.New(zapcore.NewTee(yourCore, tasaliozap.Core())).
package tasaliozap

import (
	"context"
	"log/slog"
	"slices"
	"time"

	tasalio "github.com/tasalio/go"
	"go.uber.org/zap/zapcore"
)

// Core sends entries at the client's LogLevel (default Info) and above to Tasalio as logs; an Error entry with a zap.Error field
// is also sent as an error. zap carries no context, so add one as a field, zap.Any("ctx", ctx),
// to link a record to its request's trace and person. Without a client it uses tasalio.Default().
func Core(client ...*tasalio.Client) zapcore.Core {
	if len(client) > 0 && client[0] != nil {
		return &core{c: client[0], h: client[0].SlogHandler(nil)}
	}
	return &core{h: tasalio.SlogHandler(nil)}
}

type core struct {
	c      *tasalio.Client
	h      slog.Handler
	fields []zapcore.Field
}

func (c *core) Enabled(l zapcore.Level) bool {
	return c.h.Enabled(context.Background(), slog.Level(min(int(l), 3)*4))
}

// Sync sends what is queued, since apps call it before they exit, waiting no longer than the
// default ShutdownTimeoutMs so an unreachable ingest never holds up the exit.
func (c *core) Sync() error {
	if c.c != nil {
		c.c.Flush(2 * time.Second)
	} else {
		tasalio.Flush(2 * time.Second)
	}
	return nil
}

func (c *core) With(fields []zapcore.Field) zapcore.Core {
	return &core{c: c.c, h: c.h, fields: append(slices.Clone(c.fields), fields...)}
}

func (c *core) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(e.Level) {
		return ce.AddCore(e, c)
	}
	return ce
}

func (c *core) Write(e zapcore.Entry, fields []zapcore.Field) error {
	ctx := context.Background()
	level := slog.Level(min(int(e.Level), 3) * 4)
	r := slog.NewRecord(e.Time, level, e.Message, 0)
	enc := zapcore.NewMapObjectEncoder()
	for _, f := range append(slices.Clone(c.fields), fields...) {
		if x, ok := f.Interface.(context.Context); ok {
			ctx = x
		} else if err, ok := f.Interface.(error); ok && f.Type == zapcore.ErrorType {
			r.AddAttrs(slog.Any(f.Key, err))
		} else {
			f.AddTo(enc)
		}
	}
	for k, v := range enc.Fields {
		r.AddAttrs(slog.Any(k, v))
	}
	err := c.h.Handle(ctx, r)
	// zap exits or panics after a Fatal or Panic entry; its own cores sync them for the same reason.
	if e.Level > zapcore.ErrorLevel {
		c.Sync()
	}
	return err
}
