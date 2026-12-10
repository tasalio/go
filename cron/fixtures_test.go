package tasaliocron

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"

	"github.com/robfig/cron/v3"
	tasalio "github.com/tasalio/go"
)

// The scheduler cases of the spec's heartbeats.json; the core's runner plays the rest.

type step struct {
	Do    string `json:"do"`
	Args  []any  `json:"args"`
	Steps []step `json:"steps"`
}

// A fixture's job name rendered as a Go job, whose name is its type's.
type (
	ExportHourly struct{}
	HourlySync   struct{}
	SyncOrders   struct{}
	Poller       struct{}
)

func (ExportHourly) Run() {}
func (HourlySync) Run()   {}
func (SyncOrders) Run()   {}
func (Poller) Run()       {}

var jobs = map[string]cron.Job{"ExportHourly": ExportHourly{}, "Hourly Sync": HourlySync{}, "SyncOrders": SyncOrders{}, "Poller": Poller{}}

type warnings struct {
	mu sync.Mutex
	n  int
}

func (w *warnings) Enabled(context.Context, slog.Level) bool { return true }
func (w *warnings) Handle(_ context.Context, r slog.Record) error {
	if r.Level == slog.LevelWarn {
		w.mu.Lock()
		w.n++
		w.mu.Unlock()
	}
	return nil
}
func (w *warnings) WithAttrs([]slog.Attr) slog.Handler { return w }
func (w *warnings) WithGroup(string) slog.Handler      { return w }

func TestSchedulerFixtures(t *testing.T) {
	raw, err := os.ReadFile("../spec/fixtures/heartbeats.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Scenarios []struct {
			Name, Capability string
			Options          map[string]any
			Steps            []step
			Expect           struct {
				Sent     []map[string]any
				Requests map[string]int
				Logged   []string
			}
		}
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	played := 0
	for _, sc := range f.Scenarios {
		if sc.Capability != "scheduler" {
			continue
		}
		played++
		t.Run(sc.Name, func(t *testing.T) {
			sent, logged := &record{}, &warnings{}
			o := tasalio.Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: sent, HandleSignals: tasalio.Ptr(false),
				Environment: "production", Logger: slog.New(logged)}
			for k, v := range sc.Options {
				switch k {
				case "environment":
					o.Environment = v.(string)
				case "heartbeats":
					o.Heartbeats = map[any]tasalio.HeartbeatMode{true: tasalio.HeartbeatsOn, false: tasalio.HeartbeatsOff, "all": tasalio.HeartbeatsAll}[v]
				default:
					t.Fatalf("unknown option %s", k)
				}
			}
			client := tasalio.New(o)
			defer client.Close(0)
			for _, s := range sc.Steps {
				switch s.Do {
				case "flush":
					client.Flush(0)
				case "scheduledJob":
					for _, body := range s.Steps {
						if body.Do != "value" {
							t.Fatalf("unknown job step %s", body.Do)
						}
					}
					spec, ok := s.Args[1].(string)
					if !ok {
						spec = fmt.Sprintf("@every %vs", s.Args[1].(map[string]any)["every"])
					}
					c := cron.New()
					var id cron.EntryID
					if len(s.Args) > 2 {
						id, err = AddFunc(c, spec, s.Args[2].(string), func(context.Context) error { return nil }, client)
					} else if job, ok := jobs[s.Args[0].(string)]; ok {
						id, err = Wrap(c, client).AddJob(spec, job)
					} else {
						t.Fatalf("no Go job stands for %q", s.Args[0])
					}
					if err != nil {
						t.Fatal(err)
					}
					c.Entry(id).Job.Run()
				default:
					t.Fatalf("unknown step %s", s.Do)
				}
			}
			sent.mu.Lock()
			defer sent.mu.Unlock()
			if want, ok := sc.Expect.Requests["/v1/check-ins"]; ok && len(sent.checkIns) != want {
				t.Errorf("%d check-ins, want %d", len(sent.checkIns), want)
			}
			at := 0
			for _, want := range sc.Expect.Sent {
				for ; at < len(sent.checkIns) && !matches(want["checkIn"], sent.checkIns[at]); at++ {
				}
				if at == len(sent.checkIns) {
					t.Errorf("no check-in in order matches %v; sent %v", want["checkIn"], sent.checkIns)
					break
				}
				at++
			}
			for _, level := range sc.Expect.Logged {
				if level != "warn" || logged.n == 0 {
					t.Errorf("nothing logged at %s", level)
				}
			}
		})
	}
	if played == 0 {
		t.Fatal("heartbeats.json has no scheduler case")
	}
}

// matches is a partial deep match where null means the key is absent.
func matches(want, got any) bool {
	switch w := want.(type) {
	case map[string]any:
		g, _ := got.(map[string]any)
		for k, v := range w {
			if gv, ok := g[k]; v == nil && ok || v != nil && !matches(v, gv) {
				return false
			}
		}
		return true
	default:
		return fmt.Sprint(want) == fmt.Sprint(got)
	}
}
