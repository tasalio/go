// Package logscope lets a logger integration that sees only a line's fields link it to its unit of work,
// without a public API for it.
package logscope

import "context"

// FromIDs is set by package tasalio; client is a *tasalio.Client.
var FromIDs func(client any, ctx context.Context, traceID, spanID, userID, deviceID, sessionID string) context.Context
