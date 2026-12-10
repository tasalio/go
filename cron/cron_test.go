package tasaliocron

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	tasalio "github.com/tasalio/go"
)

type record struct {
	mu       sync.Mutex
	checkIns []map[string]any
	errors   int
}

func (r *record) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch req.URL.Path {
	case "/v1/check-ins":
		var body map[string]any
		json.NewDecoder(req.Body).Decode(&body)
		r.checkIns = append(r.checkIns, body)
	case "/v1/errors":
		r.errors++
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader([]byte(`{"ok":true}`))), Header: http.Header{}}, nil
}

func TestOnlyANamedJobChecksInWithItsSchedule(t *testing.T) {
	sent := &record{}
	client := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, HandleSignals: tasalio.Ptr(false)})
	defer client.Close(0)
	zone, _ := time.LoadLocation("Europe/Amsterdam")
	c := cron.New(cron.WithLocation(zone))
	ran := 0
	nightly, err := AddFunc(c, "0 3 * * *", "nightly-sync", func(context.Context) error { ran++; return nil }, client)
	if err != nil {
		t.Fatal(err)
	}
	failing, _ := AddFunc(c, "@every 1h", "hourly-export", func(context.Context) error { ran++; return errors.New("export broke") }, client)
	seconds := cron.New(cron.WithSeconds())
	fast, _ := AddFunc(seconds, "*/10 * * * * *", "too-fast", func(context.Context) error { ran++; return nil }, client)
	plain, _ := c.AddFunc("0 4 * * *", func() { ran++ })

	c.Entry(nightly).Job.Run()
	c.Entry(failing).Job.Run()
	seconds.Entry(fast).Job.Run()
	c.Entry(plain).Job.Run()
	client.Flush(0)

	if ran != 4 {
		t.Fatalf("%d of 4 jobs ran", ran)
	}
	var got []string
	for _, in := range sent.checkIns {
		monitor, _ := json.Marshal(in["monitor"])
		got = append(got, in["handle"].(string)+" "+in["status"].(string)+" "+string(monitor))
	}
	want := []string{
		`nightly-sync start {"schedule":"0 3 * * *","timezone":"Europe/Amsterdam"}`, `nightly-sync ok null`,
		`hourly-export start {"interval_seconds":3600}`, `hourly-export fail null`,
	}
	if len(got) != len(want) {
		t.Fatalf("check-ins %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("check-in %d is %s, want %s", i, got[i], want[i])
		}
	}
	if sent.checkIns[3]["output"] != "errors.errorString: export broke" || sent.errors != 1 {
		t.Errorf("the failed run sent output %v and %d error requests", sent.checkIns[3]["output"], sent.errors)
	}
}

func TestSchedules(t *testing.T) {
	for spec, want := range map[string]tasalio.Monitor{
		"0 3 * * *":                    {Schedule: "0 3 * * *"},
		"CRON_TZ=Asia/Tokyo 0 6 * * 1": {Schedule: "0 6 * * 1", Timezone: "Asia/Tokyo"},
		"@daily":                       {Schedule: "0 0 * * *"},
		"30 0 3 * * *":                 {Schedule: "0 3 * * *"},
		"@every 90m":                   {IntervalSeconds: 5400},
	} {
		if got := monitorOf(spec, time.Local); got == nil || *got != want {
			t.Errorf("%s gives %+v, want %+v", spec, got, want)
		}
	}
	if got := monitorOf("0 0 ? * MON#1", time.Local); got != nil {
		t.Errorf("a spec with no five-field form gave %+v", got)
	}
}

func syncOrders() {}

type exporter struct{}

func (*exporter) Run() {}

func TestEveryJobChecksInByItsNameUnderHeartbeatsAll(t *testing.T) {
	sent := &record{}
	client := tasalio.New(tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, HandleSignals: tasalio.Ptr(false),
		Environment: "production", Heartbeats: tasalio.HeartbeatsAll})
	defer client.Close(0)
	c := Wrap(cron.New(), client)
	var ids []cron.EntryID
	for _, add := range []func() (cron.EntryID, error){
		func() (cron.EntryID, error) { return c.AddFunc("0 3 * * *", syncOrders) },
		func() (cron.EntryID, error) { return c.AddJob("@hourly", &exporter{}) },
		func() (cron.EntryID, error) { return c.AddFunc("0 4 * * *", func() {}) },
	} {
		id, err := add()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		c.Entry(id).Job.Run()
	}
	client.Flush(0)
	var got []string
	for _, in := range sent.checkIns {
		got = append(got, in["handle"].(string)+" "+in["status"].(string))
	}
	if want := []string{"sync-orders start", "sync-orders ok", "exporter start", "exporter ok"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("check-ins %q, want %q: a closure has no name to check in by", got, want)
	}
}
