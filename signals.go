//go:build unix

package tasalio

import (
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// One handler for the process, shared by every client with HandleSignals, and gone with the last of them.
var signals struct {
	mu      sync.Mutex
	clients map[*Client]bool
	stop    chan struct{}
}

func watchSignals(c *Client) {
	signals.mu.Lock()
	defer signals.mu.Unlock()
	if signals.clients == nil {
		signals.clients = map[*Client]bool{}
	}
	signals.clients[c] = true
	if signals.stop != nil {
		return
	}
	ch, stop := make(chan os.Signal, 1), make(chan struct{})
	signals.stop = stop
	signal.Notify(ch, syscall.SIGTERM, os.Interrupt)
	go func() {
		select {
		case <-stop:
			signal.Stop(ch)
		case sig := <-ch:
			signals.mu.Lock()
			var wg sync.WaitGroup
			for c := range signals.clients {
				wg.Go(func() { c.Flush(c.shutdown) })
			}
			signals.clients, signals.stop = nil, nil
			signals.mu.Unlock()
			wg.Wait()
			// With our channel gone the signal does again what it did before Init: by default it ends the process.
			signal.Stop(ch)
			if s, ok := sig.(syscall.Signal); ok {
				_ = syscall.Kill(syscall.Getpid(), s)
			}
		}
	}()
}

func unwatchSignals(c *Client) {
	signals.mu.Lock()
	defer signals.mu.Unlock()
	if delete(signals.clients, c); len(signals.clients) == 0 && signals.stop != nil {
		close(signals.stop)
		signals.stop = nil
	}
}
