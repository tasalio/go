//go:build !unix

package tasalio

import "os"

// raise ends the process as an unhandled Ctrl+C does on Windows: STATUS_CONTROL_C_EXIT.
func raise(os.Signal) { os.Exit(-1073741510) }
