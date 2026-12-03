// Package tasaliozerolog sends zerolog logs to Tasalio:
// zerolog.New(zerolog.MultiLevelWriter(os.Stderr, tasaliozerolog.Writer())).
package tasaliozerolog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/rs/zerolog"
	tasalio "github.com/tasalio/go"
)

// Writer sends records at the client's LogLevel (default Info) and above to Tasalio as logs; an error-level record with an
// "error" field is also sent as an error. zerolog hands writers no context, so these records
// carry no trace or person. Without a client it uses tasalio.Default().
func Writer(client ...*tasalio.Client) zerolog.LevelWriter {
	if len(client) > 0 && client[0] != nil {
		return writer{client[0].SlogHandler(nil)}
	}
	return writer{tasalio.SlogHandler(nil)}
}

type writer struct{ h slog.Handler }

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
	return len(p), w.h.Handle(context.Background(), r)
}
