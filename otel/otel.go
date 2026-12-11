// Package tasaliootel adds Tasalio to an existing OpenTelemetry tracer provider.
package tasaliootel

import (
	"context"

	tasalio "github.com/tasalio/go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Register adds Tasalio's span processor to tp: every span gets user.id, device.id and
// session.id from the Tasalio scope in its context, and every sampled span is sent through the
// client. Errors, logs, events, check-ins and outgoing traceparent headers then carry the trace id,
// span id and sampled flag of the OpenTelemetry span in their context, and the built-in tracer stops
// sending spans of its own. Put tasalio.Middleware outside otelhttp so the scope exists when the
// server span starts. Without a client it uses tasalio.Default().
func Register(tp *sdktrace.TracerProvider, client ...*tasalio.Client) {
	c := tasalio.Default()
	if len(client) > 0 && client[0] != nil {
		c = client[0]
	}
	c.UseTraceContext(func(ctx context.Context) (string, string, bool, bool) {
		sc := trace.SpanContextFromContext(ctx)
		return sc.TraceID().String(), sc.SpanID().String(), sc.IsSampled(), sc.IsValid()
	})
	tp.RegisterSpanProcessor(processor{c})
}

type processor struct{ c *tasalio.Client }

func (p processor) OnStart(ctx context.Context, s sdktrace.ReadWriteSpan) {
	user, device, session := p.c.Identity(ctx)
	for k, v := range map[string]string{"user.id": user, "device.id": device, "session.id": session} {
		if v != "" {
			s.SetAttributes(attribute.String(k, v))
		}
	}
}

func (p processor) OnEnd(s sdktrace.ReadOnlySpan) {
	if !s.SpanContext().IsSampled() {
		return
	}
	attrs := map[string]any{}
	for _, kv := range s.Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsInterface()
	}
	parent := ""
	if s.Parent().IsValid() {
		parent = s.Parent().SpanID().String()
	}
	p.c.SendSpan(tasalio.SpanData{TraceID: s.SpanContext().TraceID().String(), SpanID: s.SpanContext().SpanID().String(), ParentSpanID: parent,
		Name: s.Name(), Kind: int(s.SpanKind()), Failed: s.Status().Code == codes.Error, Start: s.StartTime(), End: s.EndTime(), Attributes: attrs})
}

func (p processor) Shutdown(ctx context.Context) error   { p.c.FlushWithContext(ctx); return nil }
func (p processor) ForceFlush(ctx context.Context) error { p.c.FlushWithContext(ctx); return nil }
