//go:build !race

package tasalio_test

import (
	"context"
	"testing"
)

// The counters of spec section 27, held to the budget itself: a change that takes one past it fails here.
// The race detector allocates on its own account, so this file is left out under -race.
func TestBudgets(t *testing.T) {
	track := testing.Benchmark(func(b *testing.B) {
		c := benchClient(b)
		ctx := c.EnterScope(context.Background())
		b.ReportAllocs()
		for b.Loop() {
			c.Track(ctx, "order_placed", map[string]any{"total_cents": 1480, "plan": "pro"})
		}
	})
	if got := track.AllocedBytesPerOp(); got > 4<<10 {
		t.Errorf("Track allocates %d B a call, past its budget of 4 KiB", got)
	}
	without := testing.Benchmark(func(b *testing.B) { serve(b, plain) })
	with := testing.Benchmark(func(b *testing.B) { serve(b, benchClient(b).Middleware(plain)) })
	if got := with.AllocedBytesPerOp() - without.AllocedBytesPerOp(); got > 8<<10 {
		t.Errorf("the middleware allocates %d B a request, past its budget of 8 KiB", got)
	}
	if got := queueAtCap(); got > 2<<20 {
		t.Errorf("1,000 queued records of 1 KiB hold %d B, past the budget of 2 MiB", got)
	}
	if conns, requests := sending(t); conns != 1 || requests != 10 {
		t.Errorf("1,000 events in ten flushes opened %d connections and made %d requests, want 1 and 10", conns, requests)
	}
	t.Logf("Track %d B and %d allocations a call; middleware %d B a request", track.AllocedBytesPerOp(), track.AllocsPerOp(), with.AllocedBytesPerOp()-without.AllocedBytesPerOp())
}
