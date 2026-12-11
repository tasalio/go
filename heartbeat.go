package tasalio

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Monitor creates the heartbeat when its handle is new, or updates it.
type Monitor struct {
	Name            string
	Schedule        string // A cron expression, or leave empty and set IntervalSeconds
	IntervalSeconds int
	Timezone        string // An IANA name
	Grace           int    // Minutes
}

// CheckInOptions are the optional parts of a check-in.
type CheckInOptions struct {
	RunID    string        // Pairs a start with its finish. WithHeartbeat makes its own
	Duration time.Duration // How long the run took
	Output   string        // The run's log; its last 10,000 bytes are sent
	Monitor  *Monitor      // Creates or updates the heartbeat
	Interval time.Duration // StartHeartbeat: time between pings. Default a minute, at least 30 seconds
}

type ping struct {
	handle string
	token  bool
	path   string
	body   []byte
}

// CheckIn reports to the heartbeat with this handle: status is "start", "ok", "fail" or an exit code
// such as "2". The check-in is queued, so it never holds up the job; Flush and Close send it.
// A handle of 32 lowercase hex characters is a monitor's token and is pinged on its own URL.
func (c *Client) CheckIn(ctx context.Context, handle, status string, opts ...CheckInOptions) {
	if c.now() == nil {
		return
	}
	defer c.guard("CheckIn")
	var o CheckInOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	c.checkIn(ctxOr(ctx), handle, status, o, "")
}

// tail is the last n bytes of s, cut on a code point.
func tail(s string, n int) string {
	if len(s) <= n {
		return strings.ToValidUTF8(s, "�")
	}
	s = s[len(s)-n:]
	for len(s) > 0 && !utf8.RuneStart(s[0]) {
		s = s[1:]
	}
	return strings.ToValidUTF8(s, "�")
}

func isToken(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !digit(s[i]) && (s[i] < 'a' || s[i] > 'f') {
			return false
		}
	}
	return true
}

func (c *Client) checkIn(ctx context.Context, handle, status string, o CheckInOptions, eventID string) {
	handle = strings.TrimSpace(handle)
	if handle == "" || strings.ContainsAny(handle, "/?#") {
		c.warn("heartbeat-handle", "a check-in needs the heartbeat's handle")
		return
	}
	if !c.beats {
		c.debug("heartbeats are off in " + c.environment + "; set Heartbeats to check in from here")
		return
	}
	token := isToken(handle)
	if !token && strings.HasPrefix(c.key, "tsl_pk_") {
		c.warn("heartbeat-key", "a check-in by handle needs the project's secret key (tsl_sk_…); nothing was sent")
		return
	}
	c.mu.Lock()
	gone := c.gone[handle]
	c.mu.Unlock()
	if gone {
		return
	}
	code := 0
	switch status {
	case "start", "ok", "fail":
	default:
		// An exit code: 0 is ok, 1 to 255 a failure with that code, anything else a failure without one.
		n, err := strconv.Atoi(strings.TrimSpace(status))
		switch {
		case err == nil && n == 0:
			status = "ok"
		case err == nil && n > 0 && n <= 255:
			status, code = "fail", n
		default:
			status = "fail"
		}
	}
	output := c.redactText(tail(o.Output, 10000+1024))
	output = tail(output, 10000)
	p := ping{handle: handle, token: token}
	if token {
		p.path = "/v1/check-ins/" + handle
		if code > 0 {
			p.path += "/" + strconv.Itoa(code)
		} else if status != "ok" {
			p.path += "/" + status
		}
		if o.RunID != "" {
			p.path += "?rid=" + url.QueryEscape(o.RunID)
		}
		p.body = []byte(output)
	} else {
		body := map[string]any{"handle": handle, "status": status, "environment": c.environment}
		put(body, "runId", o.RunID)
		put(body, "output", output)
		put(body, "release", c.release)
		put(body, "eventId", eventID)
		if o.Duration > 0 {
			body["durationMs"] = o.Duration.Milliseconds()
		}
		if code > 0 {
			body["exitCode"] = code
		}
		if trace, span, _ := c.traceOf(ctx); trace != "" {
			body["traceId"] = trace
			put(body, "spanId", span)
		}
		if m := o.Monitor; m != nil {
			monitor := map[string]any{}
			put(monitor, "name", m.Name)
			put(monitor, "schedule", m.Schedule)
			put(monitor, "timezone", m.Timezone)
			if m.IntervalSeconds > 0 {
				monitor["interval_seconds"] = m.IntervalSeconds
			}
			if m.Grace != 0 {
				monitor["grace"] = m.Grace
			}
			body["monitor"] = monitor
		}
		p.path = "/v1/check-ins"
		p.body, _ = json.Marshal(body)
	}
	c.mu.Lock()
	if c.pinging++; c.pinging == 1 {
		c.pinged = make(chan struct{})
	}
	c.mu.Unlock()
	select {
	case c.checkIns <- p:
	default:
		// The newest goes: dropping the oldest could lose a start whose finish is still sent.
		c.pingDone()
		c.warn("heartbeat-full", "dropped a check-in: 100 are already waiting to be sent")
	}
}

// ScheduledJob runs one run of a scheduled job, for scheduler integrations. A job the app named with a
// handle checks in to it, sending monitor on start; with Heartbeats set to HeartbeatsAll any other job
// checks in too, by its name made a handle. A job that runs more often than once a minute (every) is not
// checked in, with a warning: a minute is the shortest schedule a heartbeat has.
func (c *Client) ScheduledJob(ctx context.Context, name, handle string, every time.Duration, monitor *Monitor, fn func(context.Context) error) error {
	if handle == "" && c.everyJob {
		handle = handleOf(name)
	}
	if handle != "" && every > 0 && every < time.Minute {
		c.warn("schedule:"+handle, "the scheduled job "+handle+" runs more often than once a minute and is not checked in; a minute is the shortest schedule a heartbeat has")
		handle = ""
	}
	if handle == "" && fn != nil {
		return fn(ctxOr(ctx))
	}
	return c.WithHeartbeat(ctx, handle, fn, CheckInOptions{Monitor: monitor})
}

// handleOf is a job's name as a handle: lowercased, each run of characters other than a-z, 0-9, _ and -
// one -, at most 64 characters.
func handleOf(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			b.WriteRune(r)
			dash = false
		} else if !dash {
			b.WriteByte('-')
			dash = true
		}
	}
	h := b.String()
	return h[:min(len(h), 64)]
}

// WithHeartbeat sends start, runs fn as a unit of work, then sends ok, or fail with the error's type
// and message. It reports fn's error once and returns it.
func (c *Client) WithHeartbeat(ctx context.Context, handle string, fn func(context.Context) error, opts ...CheckInOptions) (err error) {
	if fn == nil {
		c.warn("heartbeat-fn", "WithHeartbeat was given no function")
		return nil
	}
	ctx = ctxOr(ctx)
	if c.now() == nil {
		return fn(ctx)
	}
	var o CheckInOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	run, start := pick(o.RunID, uuid()), time.Now()
	finish := func(status, output, eventID string) {
		defer c.guard("WithHeartbeat")
		c.checkIn(ctx, handle, status, CheckInOptions{RunID: run, Duration: max(time.Since(start), time.Millisecond), Output: output}, eventID)
	}
	func() {
		defer c.guard("WithHeartbeat")
		if c.scope(ctx) == c.base {
			ctx = c.EnterScope(ctx)
		}
		c.checkIn(ctx, handle, "start", CheckInOptions{RunID: run, Monitor: o.Monitor}, "")
	}()
	tags := map[string]string{"heartbeat.run_id": run}
	if !isToken(handle) {
		tags["heartbeat.handle"] = handle
	}
	defer func() {
		if p := recover(); p != nil {
			func() {
				defer c.guard("WithHeartbeat")
				finish("fail", "panic: "+fmt.Sprint(p), c.capturePanic(ctx, p, tags))
				c.Flush(c.shutdown)
			}()
			panic(p)
		}
		if err == nil {
			finish("ok", "", "")
			return
		}
		id := ""
		func() {
			defer c.guard("WithHeartbeat")
			id = c.CaptureException(ctx, err, Call{Tags: tags, Mechanism: "heartbeat"})
		}()
		finish("fail", strings.TrimLeft(reflect.TypeOf(err).String(), "*")+": "+message(err), id)
	}()
	return fn(ctx)
}

// Heartbeat is what StartHeartbeat returns.
type Heartbeat struct {
	stop         chan struct{}
	once         sync.Once
	used, ticked atomic.Bool
	c            *Client
	handle       string
}

// Tick says the worker's loop is alive. Once it has been called, a ping goes only when there was a
// Tick since the ping before, so a stuck loop goes silent.
func (h *Heartbeat) Tick() {
	if h != nil {
		h.used.Store(true)
		h.ticked.Store(true)
	}
}

// Stop ends the pings.
func (h *Heartbeat) Stop() {
	if h != nil {
		h.once.Do(func() {
			close(h.stop)
			if h.c != nil {
				h.c.mu.Lock()
				if h.c.workers[h.handle] == h {
					delete(h.c.workers, h.handle)
				}
				h.c.mu.Unlock()
			}
		})
	}
}

// StartHeartbeat is for a worker that runs for good: it checks in ok now and every Interval, until
// Stop or Close. A second call with the same handle returns the same heartbeat.
func (c *Client) StartHeartbeat(handle string, opts ...CheckInOptions) *Heartbeat {
	h := &Heartbeat{stop: make(chan struct{}), c: c, handle: handle}
	if c.now() == nil || !c.beats {
		return h
	}
	defer c.guard("StartHeartbeat")
	var o CheckInOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	c.mu.Lock()
	if old := c.workers[handle]; old != nil {
		c.mu.Unlock()
		return old
	}
	full := len(c.workers) >= 100
	if !full {
		c.workers[handle] = h
	}
	c.mu.Unlock()
	if full {
		c.warn("heartbeat-workers", "StartHeartbeat was called for more than 100 handles; this one sends nothing")
		return h
	}
	every := max(pick(o.Interval, time.Minute), 30*time.Second)
	c.checkIn(context.Background(), handle, "ok", CheckInOptions{Monitor: o.Monitor}, "")
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-h.stop:
				return
			case <-c.closed:
				return
			case <-tick.C:
				if !h.used.Load() || h.ticked.Swap(false) {
					c.CheckIn(context.Background(), handle, "ok")
				}
			}
		}
	}()
	return h
}

func (c *Client) pingDone() {
	c.mu.Lock()
	if c.pinging--; c.pinging == 0 {
		close(c.pinged)
	}
	c.mu.Unlock()
}

// pings sends queued check-ins one at a time, in the order they were made, until Close.
func (c *Client) pings() {
	for {
		select {
		case <-c.closed:
			return
		case p := <-c.checkIns:
			c.sendCheckIn(p)
			c.pingDone()
		}
	}
}

// pingsSent is closed once no check-in is waiting.
func (c *Client) pingsSent() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pinging == 0 {
		return closedChan
	}
	return c.pinged
}

var closedChan = func() chan struct{} { ch := make(chan struct{}); close(ch); return ch }()

// sendCheckIn tries one check-in three times, a second and then two apart, before the next one goes,
// so a start never lands after its finish.
func (c *Client) sendCheckIn(p ping) {
	defer c.guard("heartbeat")
	for attempt := 0; ; attempt++ {
		c.mu.Lock()
		gone := c.gone[p.handle]
		c.mu.Unlock()
		if gone {
			return
		}
		status, resp := c.postCheckIn(p)
		code, _ := resp["error"].(string)
		switch {
		case status >= 200 && status < 300:
			if why, ok := resp["config_refused"]; ok && c.first("config-refused:"+p.handle) {
				c.warn("heartbeat-config:"+p.handle, fmt.Sprintf("the monitor settings sent for %s were refused (%v); the check-in itself counted", p.name(), why))
			}
			return
		case status == 404:
			c.mu.Lock()
			if len(c.gone) < 1000 {
				c.gone[p.handle] = true
			}
			c.mu.Unlock()
			c.error("heartbeat-gone:"+p.handle, "there is no heartbeat for "+p.name()+"; it is not checked in again. Create it in Tasalio or pass a Monitor")
			return
		case status == 429:
			c.warn("heartbeat-limited", "a check-in for "+p.name()+" was refused: more than 60 a minute")
			return
		case status == 0 || status == 408 || status >= 500:
			if attempt < 2 {
				wait := time.NewTimer(time.Second << attempt)
				select {
				case <-wait.C:
					continue
				case <-c.closed:
					wait.Stop()
				}
			}
			c.warn("heartbeat-failed", fmt.Sprintf("a check-in for %s was not delivered (%d)", p.name(), status))
			return
		default:
			c.error("heartbeat-refused:"+p.handle, fmt.Sprintf("a check-in for %s was refused (%d %s %v)", p.name(), status, code, pick(resp["message"], any(""))))
			return
		}
	}
}

// name is the handle, or for a token its first characters: the token is a secret.
func (p ping) name() string {
	if p.token {
		return "token " + p.handle[:6] + "…"
	}
	return p.handle
}

func (c *Client) postCheckIn(p ping) (status int, resp map[string]any) {
	defer func() {
		if r := recover(); r != nil {
			status = 0
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithValue(c.live, internalKey{}, true), c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.host+p.path, bytes.NewReader(p.body))
	if err != nil {
		return 0, nil
	}
	req.Header = http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "User-Agent": {userAgent}, "Idempotency-Key": {}}
	if !p.token {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	res, err := c.rt.RoundTrip(req)
	if err != nil {
		c.debug("a check-in failed: " + err.Error())
		return 0, nil
	}
	defer discard(res)
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 1<<16))
	_ = json.Unmarshal(raw, &resp)
	return res.StatusCode, resp
}
