//go:build unix

package tasalio

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

const canSignal = true

// signalSelf sends this process a signal the app has no handler for, and waits for it to end the process.
func signalSelf(t *testing.T, name string) {
	sig := map[string]syscall.Signal{"SIGTERM": syscall.SIGTERM, "SIGINT": syscall.SIGINT}[name]
	if err := syscall.Kill(os.Getpid(), sig); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Second)
}

// exitCode is what a shell reports: 128 plus the signal for a process a signal ended.
func exitCode(err error) int {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return 0
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return exit.ExitCode()
}
