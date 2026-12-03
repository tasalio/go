// Package tasaliozap sends zap logs to Tasalio: zap.New(zapcore.NewTee(yourCore, tasaliozap.Core())).
package tasaliozap

import (
	"context"
	"log/slog"
	"slices"

	tasalio "github.com/tasalio/go"
	"go.uber.org/zap/zapcore"
)

// Core sends entries at Info and above to Tasalio as logs; an Error entry with a zap.Error field
// is also sent as an error. zap carries no context, so add one as a field, zap.Any("ctx", ctx),
// to link a record to its request's trace and person. Without a client it uses tasalio.Default().
func Core(client ...*tasalio.Client) zapcore.Core {
	if len(client) > 0 && client[0] != nil {
		return &core{h: client[0].SlogHandler(nil)}
	}
	return &core{h: tasalio.SlogHandler(nil)}
}

type core struct {
	h      slog.Handler
	fields []zapcore.Field
}

func (c *core) Enabled(l zapcore.Level) bool { return l >= zapcore.InfoLevel }
func (c *core) Sync() error                  { return nil }

func (c *core) With(fields []zapcore.Field) zapcore.Core {
	return &core{h: c.h, fields: append(slices.Clone(c.fields), fields...)}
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
	return c.h.Handle(ctx, r)
}
