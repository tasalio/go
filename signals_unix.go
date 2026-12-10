//go:build unix

package tasalio

import (
	"os"
	"syscall"
)

func raise(sig os.Signal) {
	if s, ok := sig.(syscall.Signal); ok {
		_ = syscall.Kill(syscall.Getpid(), s)
	}
}
