// Package tasaliocron checks the jobs of github.com/robfig/cron/v3 in to Tasalio heartbeats:
// tasaliocron.AddFunc(c, "0 3 * * *", "nightly-sync", syncOrders).
package tasaliocron

import (
	"context"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"time"
	"unicode"

	"github.com/robfig/cron/v3"
	tasalio "github.com/tasalio/go"
)

// AddFunc adds fn to c on spec, as c.AddFunc does, and checks each run in to the heartbeat named handle:
// start, carrying the schedule so the heartbeat is made or kept up to date, then ok, or fail with the
// error fn returns, which is also reported. A job that runs more often than once a minute runs unwatched,
// with a warning: a minute is the shortest schedule a heartbeat has. Without a client it uses
// tasalio.Default().
func AddFunc(c *cron.Cron, spec, handle string, fn func(context.Context) error, client ...*tasalio.Client) (cron.EntryID, error) {
	return add(c, spec, "", handle, fn, client)
}

// Cron is a robfig/cron scheduler whose AddFunc and AddJob add jobs as its own do, for an app that
// checks in every scheduled job: with Heartbeats set to tasalio.HeartbeatsAll each job added through it
// checks in by its name, the words of its type's or its function's name (SyncOrders is sync-orders).
// A closure has no name and runs unwatched. Without it, jobs added through it never check in.
type Cron struct {
	*cron.Cron
	client []*tasalio.Client
}

// Wrap is c with AddFunc and AddJob that check every job in under tasalio.HeartbeatsAll.
func Wrap(c *cron.Cron, client ...*tasalio.Client) *Cron {
	return &Cron{c, client}
}

func (w *Cron) AddFunc(spec string, cmd func()) (cron.EntryID, error) {
	return w.AddJob(spec, cron.FuncJob(cmd))
}

func (w *Cron) AddJob(spec string, job cron.Job) (cron.EntryID, error) {
	return add(w.Cron, spec, nameOf(job), "", func(context.Context) error { job.Run(); return nil }, w.client)
}

func add(c *cron.Cron, spec, name, handle string, fn func(context.Context) error, client []*tasalio.Client) (cron.EntryID, error) {
	ready := make(chan struct{})
	var every time.Duration
	var monitor *tasalio.Monitor
	id, err := c.AddFunc(spec, func() {
		<-ready
		var t *tasalio.Client
		if len(client) > 0 && client[0] != nil {
			t = client[0]
		} else {
			t = tasalio.Default()
		}
		_ = t.ScheduledJob(context.Background(), name, handle, every, monitor, fn)
	})
	if err != nil {
		return id, err
	}
	defer close(ready)
	// The schedule is asked for its next two runs, so every syntax the app's parser takes is measured the same way.
	schedule := c.Entry(id).Schedule
	first := schedule.Next(time.Now())
	every = schedule.Next(first).Sub(first)
	monitor = monitorOf(spec, c.Location())
	return id, nil
}

var closure = regexp.MustCompile(`(^|\.)func\d+(\.|$)`)

// nameOf is a job's name in words: its type's, or for a function its own, without the package.
func nameOf(job cron.Job) string {
	if f, ok := job.(cron.FuncJob); ok {
		name := runtime.FuncForPC(reflect.ValueOf(f).Pointer()).Name()
		name = strings.TrimSuffix(name[strings.LastIndexByte(name, '/')+1:], "-fm")
		if _, name, _ = strings.Cut(name, "."); closure.MatchString(name) {
			return ""
		}
		return spaced(strings.NewReplacer("(*", "", "(", "", ")", "").Replace(name))
	}
	t := reflect.TypeOf(job)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return spaced(t.Name())
}

// spaced puts a space between the words of a Go name: HTTPExport is HTTP Export.
func spaced(name string) string {
	var b strings.Builder
	rs := []rune(name)
	for i, r := range rs {
		if i > 0 && unicode.IsUpper(r) && (!unicode.IsUpper(rs[i-1]) || i+1 < len(rs) && unicode.IsLower(rs[i+1])) {
			b.WriteByte(' ')
		}
		b.WriteRune(r)
	}
	return b.String()
}

var descriptors = map[string]string{"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *", "@weekly": "0 0 * * 0",
	"@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *"}

// monitorOf is the schedule as a heartbeat takes it: five cron fields in a time zone, or an interval.
// nil means the spec has no such form, and the job checks in to a heartbeat made in Tasalio.
func monitorOf(spec string, zone *time.Location) *tasalio.Monitor {
	m := &tasalio.Monitor{}
	if zone != nil && zone != time.Local {
		m.Timezone = zone.String()
	}
	spec = strings.TrimSpace(spec)
	if strings.HasPrefix(spec, "TZ=") || strings.HasPrefix(spec, "CRON_TZ=") {
		tz, rest, _ := strings.Cut(spec, " ")
		_, m.Timezone, _ = strings.Cut(tz, "=")
		spec = strings.TrimSpace(rest)
	}
	if every, ok := strings.CutPrefix(spec, "@every "); ok {
		d, err := time.ParseDuration(strings.TrimSpace(every))
		if err != nil {
			return nil
		}
		// An interval counts from the last run, in no time zone.
		return &tasalio.Monitor{IntervalSeconds: int(d.Seconds())}
	}
	if expr, ok := descriptors[spec]; ok {
		spec = expr
	}
	fields := strings.Fields(spec)
	if len(fields) == 6 && strings.Trim(fields[0], "0123456789") == "" {
		fields = fields[1:] // a parser with seconds: the second a run starts on is inside any grace
	}
	if len(fields) != 5 || strings.ContainsAny(spec, "@?") {
		return nil
	}
	m.Schedule = strings.Join(fields, " ")
	return m
}
