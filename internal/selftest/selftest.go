// Package selftest marks the context cmd/verify sends its own signals with: no sample rate holds
// those back, so the command tests the setup and not the rates.
package selftest

import "context"

type key struct{}

func Context(ctx context.Context) context.Context { return context.WithValue(ctx, key{}, true) }

func Is(ctx context.Context) bool { return ctx != nil && ctx.Value(key{}) != nil }
