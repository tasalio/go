package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The test binary runs main itself when asked, so each case is a real process with its own environment.
func TestMain(m *testing.M) {
	if os.Getenv("VERIFY_RUN") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestVerifySaysOKOnlyWhenEverySignalWasAccepted(t *testing.T) {
	ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(202)
		w.Write([]byte(`{"received":1,"rejected":0,"errors":[]}`))
	}))
	defer ingest.Close()
	for name, tc := range map[string]struct {
		env  []string
		code int
		last string
	}{
		"a secret key":         {[]string{"TASALIO_KEY=tsl_sk_test"}, 0, "OK: the error, event, log and span were accepted"},
		"no key":               {[]string{"TASALIO_KEY="}, 1, "FAILED: nothing was sent: the key is missing, set TASALIO_KEY"},
		"switched off":         {[]string{"TASALIO_KEY=tsl_sk_test", "TASALIO_ENABLED=false"}, 1, "FAILED: nothing was sent: Tasalio is switched off (TASALIO_ENABLED is false)"},
		"switched off, no key": {[]string{"TASALIO_KEY=", "TASALIO_ENABLED=0"}, 1, "FAILED: nothing was sent: Tasalio is switched off (TASALIO_ENABLED is false)"},
		"a public key":         {[]string{"TASALIO_KEY=tsl_pk_test"}, 1, "FAILED: not sent: log, span; the lines above say why"},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(append(os.Environ(), "VERIFY_RUN=1", "TASALIO_HOST="+ingest.URL, "TASALIO_ENABLED=", "TASALIO_TRACES_SAMPLE_RATE=0"), tc.env...)
			out, _ := cmd.CombinedOutput()
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if last := lines[len(lines)-1]; last != tc.last || cmd.ProcessState.ExitCode() != tc.code {
				t.Errorf("exit %d, want %d, after:\n%s", cmd.ProcessState.ExitCode(), tc.code, out)
			}
		})
	}
}
