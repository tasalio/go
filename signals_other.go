//go:build !unix

package tasalio

// Without POSIX signals there is no way to end as the signal would have, so no handler is installed.
func watchSignals(*Client) {}

func unwatchSignals(*Client) {}
