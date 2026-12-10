//go:build !unix

package tasalio

import (
	"errors"
	"os/exec"
	"testing"
)

const canSignal = false

func signalSelf(t *testing.T, _ string) { t.Fatal("this platform has no SIGTERM to send a process") }

func exitCode(err error) int {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return 0
	}
	return exit.ExitCode()
}
