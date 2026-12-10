// Package tasaliocron checks the jobs of github.com/robfig/cron/v3 in to Tasalio heartbeats:
// tasaliocron.AddFunc(c, "0 3 * * *", "nightly-sync", syncOrders).
package tasaliocron

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	tasalio "github.com/tasalio/go"
)

// AddFunc adds fn to c on spec, as c.AddFunc does, and checks each run in to the heartbeat named handle:
// start, carrying the schedule so the heartbeat is made or kept up to date, then ok, or fail with the
// error fn returns, which is also reported. Only jobs added through here check in. A job that runs
// more often than once a minute runs unwatched, with a warning: a minute is the shortest schedule a
// heartbeat has. Without a client it uses tasalio.Default().
func AddFunc(c *cron.Cron, spec, handle string, fn func(context.Context) error, client ...*tasalio.Client) (cron.EntryID, error) {
	watched, ready := true, make(chan struct{})
	var monitor *tasalio.Monitor
	id, err := c.AddFunc(spec, func() {
		<-ready
		var t *tasalio.Client
		if len(client) > 0 && client[0] != nil {
			t = client[0]
		} else {
			t = tasalio.Default()
		}
		if !watched {
			_ = fn(context.Background())
			return
		}
		_ = t.WithHeartbeat(context.Background(), handle, fn, tasalio.CheckInOptions{Monitor: monitor})
	})
	if err != nil {
		return id, err
	}
	defer close(ready)
	// The schedule is asked for its next two runs, so every syntax the app's parser takes is measured the same way.
	schedule := c.Entry(id).Schedule
	first := schedule.Next(time.Now())
	if every := schedule.Next(first).Sub(first); every < time.Minute {
		watched = false
		slog.Warn("tasalio: the cron job " + handle + " runs more often than once a minute and is not checked in; a minute is the shortest schedule a heartbeat has")
		return id, nil
	}
	monitor = monitorOf(spec, c.Location())
	return id, nil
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
