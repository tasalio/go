package tasalio

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxBody = 5 << 20

type entry struct {
	cat   string
	body  []byte
	tries int
}

// lane is one endpoint's queue.
type lane struct {
	path  string
	cats  []string
	max   int
	items []*entry
}

// sender owns the queues and the one policy for what each answer means (SPEC section 15).
type sender struct {
	c       *Client
	mu      sync.Mutex
	gate    chan struct{}
	lanes   []*lane
	byCat   map[string]*lane
	counts  map[[2]string]int
	until   map[string]time.Time
	strikes map[string]int
	stopped bool
	billed  bool
	plain   bool
	lastRep time.Time
}

func newSender(c *Client) *sender {
	errs := &lane{path: "/v1/errors", cats: []string{"error"}, max: 50}
	batch := &lane{path: "/v1/batch", cats: []string{"event", "identify"}, max: 1000}
	logs := &lane{path: "/v1/logs", cats: []string{"log"}, max: 1000}
	spans := &lane{path: "/v1/traces", cats: []string{"span"}, max: 1000}
	return &sender{c: c, gate: make(chan struct{}, 1), lanes: []*lane{errs, batch, logs, spans},
		byCat:  map[string]*lane{"error": errs, "event": batch, "identify": batch, "log": logs, "span": spans},
		counts: map[[2]string]int{}, until: map[string]time.Time{}, strikes: map[string]int{}}
}

func (s *sender) count(reason, cat string, n int) {
	if s == nil || n < 1 {
		return
	}
	s.c.debug(fmt.Sprintf("dropped %d %s (%s)", n, cat, reason))
	s.mu.Lock()
	s.counts[[2]string{reason, cat}] += n
	s.mu.Unlock()
}

// add queues one record, serialised now so a hook's unserialisable result costs only that record.
func (s *sender) add(cat string, item map[string]any) bool {
	b, err := marshal(item)
	if err != nil || len(b) > maxBody {
		s.c.warn("unserialisable:"+cat, fmt.Sprintf("dropped a %s that cannot be sent as JSON", cat))
		s.count("invalid", cat, 1)
		return false
	}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		s.count("send_error", cat, 1)
		return false
	}
	l := s.byCat[cat]
	if len(l.items) >= s.c.maxQueue() {
		s.counts[[2]string{"queue_overflow", l.items[0].cat}]++
		l.items = l.items[1:]
	}
	l.items = append(l.items, &entry{cat: cat, body: b})
	n := len(l.items)
	s.mu.Unlock()
	if n >= s.c.flushAt {
		s.c.poke()
	}
	return true
}

func (c *Client) maxQueue() int {
	if c.o.MaxQueueSize > 0 {
		return c.o.MaxQueueSize
	}
	return 1000
}

func marshal(v any) (b []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%v", p)
		}
	}()
	return json.Marshal(v)
}

func (s *sender) pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, l := range s.lanes {
		n += len(l.items)
	}
	return n
}

// background is the timer's flush. Counts alone go at most once a minute.
func (s *sender) background(tick bool) {
	defer s.c.guard("send")
	if tick {
		s.c.refreshConfig()
	}
	s.mu.Lock()
	reports := len(s.counts) > 0 && time.Since(s.lastRep) > time.Minute
	s.mu.Unlock()
	if s.pending() > 0 || tick && reports {
		ctx, cancel := context.WithTimeout(s.c.bg, s.c.shutdown)
		defer cancel()
		s.flush(ctx)
	}
}

// flush answers whether every record queued at the call was accepted, by the time ctx ends.
func (s *sender) flush(ctx context.Context) bool {
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		s.c.debug("flush gave up waiting for the flush before it")
		return false
	}
	defer func() { <-s.gate }()
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return false
	}
	owed := map[*entry]bool{}
	for _, l := range s.lanes {
		for _, e := range l.items {
			owed[e] = true
		}
	}
	s.mu.Unlock()
	if len(owed) == 0 {
		s.sendReport(ctx)
		return true
	}
	ok := true
	for _, l := range s.lanes {
		if !s.drain(ctx, l, owed) {
			ok = false
		}
	}
	s.sendReport(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	return ok && !s.stopped
}

func (s *sender) held(cats []string) bool {
	for _, cat := range cats {
		if time.Now().Before(s.until[cat]) {
			return true
		}
	}
	return false
}

type outcome int

const (
	answered outcome = iota
	split
	wait
)

func (s *sender) drain(ctx context.Context, l *lane, owed map[*entry]bool) bool {
	limit, failed := l.max, false
	for ctx.Err() == nil {
		s.mu.Lock()
		if s.stopped || s.held(l.cats) {
			s.mu.Unlock()
			break
		}
		var chunk []*entry
		size := 0
		for _, e := range l.items {
			if owed[e] && len(chunk) < limit && (len(chunk) == 0 || size+len(e.body) < maxBody-4096) {
				chunk = append(chunk, e)
				size += len(e.body)
			}
		}
		s.mu.Unlock()
		if len(chunk) == 0 {
			break
		}
		out, bad := s.send(ctx, l, chunk)
		failed = failed || bad
		if out == wait {
			break
		}
		if out == split && len(chunk) == 1 {
			s.remove(l, chunk)
			s.count("invalid", chunk[0].cat, 1)
			s.c.warn("too-large", "dropped one record the server refused as too large")
			failed = true
			continue
		}
		limit = l.max
		if out == split {
			limit = len(chunk) / 2
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range l.items {
		if owed[e] {
			return false
		}
	}
	return !failed
}

func (s *sender) remove(l *lane, chunk []*entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gone := map[*entry]bool{}
	for _, e := range chunk {
		gone[e] = true
	}
	kept := l.items[:0]
	for _, e := range l.items {
		if !gone[e] {
			kept = append(kept, e)
		}
	}
	l.items = kept
}

// abandon gives up on what is still queued, at close.
func (s *sender) abandon() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.lanes {
		for _, e := range l.items {
			s.counts[[2]string{"send_error", e.cat}]++
		}
		l.items = nil
	}
}

func (s *sender) snapshot() map[[2]string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.counts) == 0 {
		return nil
	}
	taken := map[[2]string]int{}
	for k, v := range s.counts {
		taken[k] = v
	}
	return taken
}

func (s *sender) commit(taken map[[2]string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range taken {
		if s.counts[k] -= v; s.counts[k] <= 0 {
			delete(s.counts, k)
		}
	}
	s.lastRep = time.Now()
}

func (s *sender) body(l *lane, chunk []*entry) ([]byte, map[[2]string]int) {
	var b bytes.Buffer
	list := func(entries []*entry) {
		b.WriteByte('[')
		for i, e := range entries {
			if i > 0 {
				b.WriteByte(',')
			}
			b.Write(e.body)
		}
		b.WriteByte(']')
	}
	switch l.path {
	case "/v1/logs", "/v1/traces":
		kind, records := "Logs", "logRecords"
		if l.path == "/v1/traces" {
			kind, records = "Spans", "spans"
		}
		res, _ := json.Marshal(otlpAttrs(s.c.resource()))
		fmt.Fprintf(&b, `{"resource%s":[{"resource":{"attributes":%s},"scope%s":[{"scope":{"name":%q,"version":%q},%q:`, kind, res, kind, lib, Version, records)
		list(chunk)
		b.WriteString("}]}]}")
		return b.Bytes(), nil
	}
	var events, ids []*entry
	for _, e := range chunk {
		if e.cat == "identify" {
			ids = append(ids, e)
		} else {
			events = append(events, e)
		}
	}
	if l.path == "/v1/errors" {
		b.WriteString(`{"errors":`)
	} else {
		b.WriteString(`{"batch":`)
	}
	list(events)
	if len(ids) > 0 {
		b.WriteString(`,"identify":`)
		list(ids)
	}
	ctx, _ := json.Marshal(map[string]any{"$lib": lib, "$lib_version": Version, "$spec": specVersion, "release": s.c.release, "environment": s.c.environment, "$runtime": "go", "$runtime_version": runtime.Version()})
	b.WriteString(`,"context":`)
	b.Write(ctx)
	taken := s.snapshot()
	if taken != nil {
		var discarded []map[string]any
		for k, n := range taken {
			discarded = append(discarded, map[string]any{"reason": k[0], "category": k[1], "quantity": n})
		}
		rep, _ := json.Marshal(map[string]any{"discarded": discarded})
		b.WriteString(`,"client_report":`)
		b.Write(rep)
	}
	b.WriteByte('}')
	return b.Bytes(), taken
}

func (s *sender) sendReport(ctx context.Context) {
	s.mu.Lock()
	skip := s.stopped || len(s.counts) == 0 || s.held([]string{"event", "identify"})
	s.mu.Unlock()
	if skip {
		return
	}
	body, taken := s.body(s.lanes[1], nil)
	if status, _, _ := s.post(ctx, "/v1/batch", body); status >= 200 && status < 300 {
		s.commit(taken)
	}
}

// post makes one attempt, bounded by RequestTimeoutMs and ctx. Status 0 means no answer.
func (s *sender) post(ctx context.Context, path string, body []byte) (status int, resp map[string]any, h http.Header) {
	defer func() {
		if p := recover(); p != nil {
			s.c.warn("transport", fmt.Sprintf("the transport panicked: %v", p))
			status = 0
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithValue(ctx, internalKey{}, true), s.c.timeout)
	defer cancel()
	header := http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + s.c.key}, "User-Agent": {userAgent}}
	if len(body) > 1024 && !s.plain {
		var z bytes.Buffer
		w := gzip.NewWriter(&z)
		w.Write(body)
		w.Close()
		body = z.Bytes()
		header.Set("Content-Encoding", "gzip")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.c.host+path, bytes.NewReader(body))
	if err != nil {
		s.c.warn("host", "the host is not a URL: "+s.c.host)
		return 0, nil, nil
	}
	req.Header = header
	res, err := s.c.rt.RoundTrip(req)
	if err != nil {
		s.c.debug("send failed: " + err.Error())
		return 0, nil, nil
	}
	defer discard(res)
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<16))
	if err != nil {
		return 0, nil, nil
	}
	_ = json.Unmarshal(raw, &resp)
	s.c.debug(fmt.Sprintf("%s answered %d", path, res.StatusCode))
	return res.StatusCode, resp, res.Header
}

// discard reads what is left of a body, up to a bound, so the connection can be reused.
func discard(res *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1<<16))
	res.Body.Close()
}

func retryAfter(h http.Header) float64 {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0
	}
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		return max(0, n)
	}
	if t, err := http.ParseTime(v); err == nil {
		return max(0, time.Until(t).Seconds())
	}
	return 0
}

type decision struct {
	action  string // drop, degrade, shutdown, split, hold, retry
	code    string
	wait    float64 // seconds; 0 means the local schedule
	cats    []string
	billing bool
}

// decide maps one answer to what to do with the request that got it (fixtures/responses.json).
func decide(cats []string, status int, resp map[string]any, h http.Header) decision {
	code, _ := resp["error"].(string)
	if code == "" {
		code, _ = resp["message"].(string)
	}
	d := decision{code: code, cats: cats}
	switch {
	case status >= 200 && status < 300:
		d.action = "drop"
	case status >= 300 && status < 400 || status == 401 || status == 403:
		d.action = "shutdown"
	case status == 400 && strings.Contains(strings.ToLower(code), "gzip"):
		d.action = "degrade"
	case status == 413:
		d.action = "split"
	case status == 429:
		d.action, d.wait = "hold", retryAfter(h)
		if n, names, ok := strings.Cut(h.Get("X-RateLimit-Categories"), ":"); ok {
			if secs, _ := strconv.ParseFloat(strings.TrimSpace(n), 64); secs > 0 {
				d.wait = secs
			}
			var narrowed []string
			for _, cat := range cats {
				for _, name := range strings.Split(names, ";") {
					if strings.TrimSpace(name) == cat {
						narrowed = append(narrowed, cat)
					}
				}
			}
			if len(narrowed) > 0 {
				d.cats = narrowed
			}
		}
		if d.billing = strings.Contains(code, "monthly") && strings.Contains(code, "cap_exceeded"); d.billing && (d.wait <= 0 || d.wait > 21600) {
			d.wait = 21600
		}
	case status >= 400 && status < 500:
		d.action = "drop"
	default:
		d.action, d.wait = "retry", retryAfter(h)
		if status == 503 && d.wait == 0 {
			d.wait = 10
		}
	}
	return d
}

// send delivers one chunk and acts on the answer. bad is true when a record was refused.
func (s *sender) send(ctx context.Context, l *lane, chunk []*entry) (out outcome, bad bool) {
	body, taken := s.body(l, chunk)
	for attempt := 0; ; attempt++ {
		status, resp, h := s.post(ctx, l.path, body)
		if status == 0 && ctx.Err() != nil {
			return wait, false
		}
		d := decide(l.cats, status, resp, h)
		switch d.action {
		case "drop":
			s.remove(l, chunk)
			if status >= 300 {
				s.count("invalid", chunk[0].cat, len(chunk))
				s.c.warn("refused:"+l.path+d.code, fmt.Sprintf("%s refused %d record(s) (%d %s); they were dropped", l.path, len(chunk), status, d.code))
				return answered, true
			}
			s.commit(taken)
			s.mu.Lock()
			for _, cat := range l.cats {
				delete(s.until, cat)
				delete(s.strikes, cat)
			}
			s.mu.Unlock()
			return answered, s.rejected(l, chunk, resp) > 0
		case "degrade":
			if !s.plain {
				s.plain = true
				s.c.warn("gzip", "the server could not inflate a compressed request; compression is off from now on")
				continue
			}
			s.remove(l, chunk)
			s.count("invalid", chunk[0].cat, len(chunk))
			return answered, true
		case "shutdown":
			s.mu.Lock()
			s.stopped = true
			s.mu.Unlock()
			if status < 400 {
				s.c.error("redirect", fmt.Sprintf("the host answered with a redirect (%d), which is never followed; nothing more is sent. Set Host to the ingest address itself", status))
			} else {
				s.c.error("key", fmt.Sprintf("the key was refused (%d %s); nothing more is sent", status, d.code))
				s.abandon()
			}
			return wait, true
		case "split":
			return split, false
		case "hold":
			s.mu.Lock()
			first := d.billing && !s.billed
			s.billed = s.billed || d.billing
			s.hold(d.cats, d.wait, false)
			s.mu.Unlock()
			s.c.debug(fmt.Sprintf("%s answered %d; %v held", l.path, status, d.cats))
			if first {
				s.c.error("billing", "the monthly cap was reached ("+d.code+"); sending pauses and is retried every six hours at most")
			}
			return wait, false
		}
		if d.wait == 0 && attempt < 2 && room(ctx, time.Second) {
			pause := time.NewTimer(time.Duration(100<<attempt+rand.IntN(100)) * time.Millisecond)
			select {
			case <-pause.C:
				continue
			case <-ctx.Done():
				pause.Stop()
				return wait, false
			}
		}
		tries := 0
		for _, e := range chunk {
			e.tries++
			tries = max(tries, e.tries)
		}
		if tries >= 10 {
			s.remove(l, chunk)
			s.count("send_error", chunk[0].cat, len(chunk))
			s.c.warn("gave-up:"+l.path, fmt.Sprintf("dropped %d record(s) after %d failed attempts", len(chunk), tries))
			return answered, true
		}
		s.mu.Lock()
		s.hold(l.cats, d.wait, true)
		s.mu.Unlock()
		s.c.debug(fmt.Sprintf("%s failed (%d); %d record(s) kept for a later retry", l.path, status, len(chunk)))
		return wait, false
	}
}

// room is true when ctx has more than d left.
func room(ctx context.Context, d time.Duration) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() == nil && (!ok || time.Until(deadline) > d)
}

// rejected counts the records a 2xx says were not kept.
func (s *sender) rejected(l *lane, chunk []*entry, resp map[string]any) int {
	if p, ok := resp["partialSuccess"].(map[string]any); ok {
		for _, k := range []string{"rejectedLogRecords", "rejectedSpans"} {
			if n, _ := strconv.Atoi(fmt.Sprint(p[k])); n > 0 {
				s.count("invalid", chunk[0].cat, n)
				s.c.warn("partial:"+l.path, fmt.Sprintf("%s rejected %d record(s): %v", l.path, n, p["errorMessage"]))
				return n
			}
		}
	}
	for _, k := range []string{"traits_dropped", "identify_ignored"} {
		if v, ok := resp[k]; ok {
			s.c.warn(k, fmt.Sprintf("%s: %v", k, v))
		}
	}
	list, _ := resp["errors"].([]any)
	n := 0
	for _, r := range list {
		m, _ := r.(map[string]any)
		s.c.warn("rejected:"+fmt.Sprint(m["code"]), fmt.Sprintf("%s rejected a record: %v", l.path, m["code"]))
		n++
	}
	if n > 0 {
		s.count("invalid", chunk[0].cat, n)
	}
	return n
}

// hold pauses categories: for the server's wait, or the local schedule (3 s doubling to 30 min, ±50%).
// With floor the wait is never shorter than the schedule. Callers hold s.mu.
func (s *sender) hold(cats []string, secs float64, floor bool) {
	for _, cat := range cats {
		s.strikes[cat]++
		sched := min(3*time.Second<<min(s.strikes[cat]-1, 10), 30*time.Minute)
		sched = sched/2 + time.Duration(rand.Int64N(int64(sched)))
		server := time.Duration(min(secs, 21600) * float64(time.Second))
		d := sched
		if server > 0 && !floor {
			d = server
		} else if floor {
			d = max(server, sched)
		}
		if until := time.Now().Add(d); until.After(s.until[cat]) {
			s.until[cat] = until
		}
	}
}

// refreshConfig reloads /v1/config once its max-age has passed.
func (c *Client) refreshConfig() {
	c.mu.Lock()
	due := !c.configAt.IsZero() && time.Now().After(c.configAt)
	if due {
		c.configAt = time.Time{}
	}
	c.mu.Unlock()
	if due {
		go c.loadConfig()
	}
}

// loadConfig reads /v1/config. The server can turn things down, never up.
func (c *Client) loadConfig() {
	defer c.configOnce.Do(func() { close(c.configLoaded) })
	defer c.guard("config")
	ttl := time.Minute
	defer func() {
		c.mu.Lock()
		c.configAt = time.Now().Add(ttl)
		c.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.WithValue(c.bg, internalKey{}, true), c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.host+"/v1/config", nil)
	if err != nil {
		return
	}
	req.Header = http.Header{"Authorization": {"Bearer " + c.key}, "User-Agent": {userAgent}}
	res, err := c.rt.RoundTrip(req)
	if err != nil {
		c.debug("config could not be read: " + err.Error())
		return
	}
	defer discard(res)
	if _, v, ok := strings.Cut(res.Header.Get("Cache-Control"), "max-age="); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(strings.Split(v, ",")[0])); err == nil && n >= 60 {
			ttl = time.Duration(n) * time.Second
		}
	}
	if res.StatusCode != 200 {
		c.debug(fmt.Sprintf("config answered %d; local options apply", res.StatusCode))
		return
	}
	var cfg struct {
		Enabled          *bool           `json:"enabled"`
		Services         map[string]bool `json:"services"`
		ErrorSampleRate  *float64        `json:"error_sample_rate"`
		EventSampleRate  *float64        `json:"event_sample_rate"`
		TracesSampleRate *float64        `json:"traces_sample_rate"`
		MinSDKVersion    any             `json:"min_sdk_version"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&cfg) != nil {
		return
	}
	n := c.local
	if cfg.Enabled != nil && !*cfg.Enabled {
		n.enabled = false
	}
	minimum, _ := cfg.MinSDKVersion.(map[string]any)
	if v, _ := minimum[lib].(string); v != "" && older(Version, v) {
		n.enabled = false
		c.warn("min-sdk", fmt.Sprintf("this SDK (%s) is older than the project allows (%s); nothing is sent. Upgrade github.com/tasalio/go", Version, minimum[lib]))
	}
	for k, v := range cfg.Services {
		switch k {
		case "errors":
			n.errors = n.errors && v
		case "events":
			n.events = n.events && v
		case "logs":
			n.logs = n.logs && v
		case "traces":
			n.traces = n.traces && v
		}
	}
	for _, r := range []struct {
		local  *float64
		remote *float64
	}{{&n.errorRate, cfg.ErrorSampleRate}, {&n.eventRate, cfg.EventSampleRate}, {&n.traceRate, cfg.TracesSampleRate}} {
		if r.remote != nil && *r.remote >= 0 && *r.remote < *r.local {
			*r.local = *r.remote
		}
	}
	c.set.Store(&n)
}

func older(have, want string) bool {
	a, b := strings.Split(have, "."), strings.Split(want, ".")
	for i := 0; i < 3; i++ {
		var x, y int
		if i < len(a) {
			x, _ = strconv.Atoi(a[i])
		}
		if i < len(b) {
			y, _ = strconv.Atoi(b[i])
		}
		if x != y {
			return x < y
		}
	}
	return false
}

// CheckIn pings a heartbeat: status is "start", "ok", "fail" or an exit code "0" to "255".
// runID pairs a start with its finish. The ping is queued, so it never holds up the job;
// Flush and Close send it.
func (c *Client) CheckIn(ctx context.Context, token, status, runID string) {
	if c.now() == nil {
		return
	}
	defer c.guard("CheckIn")
	c.ping(token, status, runID, "")
}

// WithHeartbeat sends start, runs fn, then ok, or fail with the error's message. It returns fn's error.
func (c *Client) WithHeartbeat(ctx context.Context, token string, fn func(context.Context) error) (err error) {
	if fn == nil {
		c.warn("heartbeat-fn", "WithHeartbeat was given no function")
		return nil
	}
	run := uuid()
	live := c.now() != nil
	ping := func(status, body string) {
		if live {
			defer c.guard("WithHeartbeat")
			c.ping(token, status, run, body)
		}
	}
	ping("start", "")
	defer func() {
		if p := recover(); p != nil {
			ping("fail", fmt.Sprint(p))
			if live {
				c.Flush(c.shutdown)
			}
			panic(p)
		}
		if err != nil {
			ping("fail", err.Error())
		} else {
			ping("ok", "")
		}
	}()
	return fn(ctxOr(ctx))
}

type checkIn struct{ path, body string }

func (c *Client) ping(token, status, run, body string) {
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, "/?#") {
		c.warn("heartbeat-token", "a heartbeat needs the monitor's token")
		return
	}
	path := "/v1/check-ins/" + url.PathEscape(token)
	switch status {
	case "", "ok":
	case "start", "fail":
		path += "/" + status
	default:
		if n, err := strconv.Atoi(status); err != nil || n < 0 || n > 255 {
			c.warn("heartbeat-status", "a heartbeat status is start, ok, fail or an exit code from 0 to 255")
			return
		}
		path += "/" + status
	}
	if run != "" {
		path += "?rid=" + url.QueryEscape(run)
	}
	c.mu.Lock()
	if c.pinging++; c.pinging == 1 {
		c.pinged = make(chan struct{})
	}
	c.mu.Unlock()
	select {
	case c.checkIns <- checkIn{path, clip(body, 10000)}:
	default:
		c.pingDone()
		c.warn("heartbeat-full", "dropped a heartbeat ping: 100 are already waiting to be sent")
	}
}

func (c *Client) pingDone() {
	c.mu.Lock()
	if c.pinging--; c.pinging == 0 {
		close(c.pinged)
	}
	c.mu.Unlock()
}

// pings sends queued heartbeat pings one at a time, in order, until Close.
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

// pingsSent is closed once no ping is waiting.
func (c *Client) pingsSent() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pinging == 0 {
		return closedChan
	}
	return c.pinged
}

var closedChan = func() chan struct{} { ch := make(chan struct{}); close(ch); return ch }()

func (c *Client) sendCheckIn(p checkIn) {
	defer c.guard("heartbeat")
	ctx, cancel := context.WithTimeout(context.WithValue(c.live, internalKey{}, true), c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.host+p.path, strings.NewReader(p.body))
	if err != nil {
		return
	}
	req.Header = http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "User-Agent": {userAgent}}
	res, err := c.rt.RoundTrip(req)
	if err != nil {
		c.warn("heartbeat", "a heartbeat ping failed: "+err.Error())
		return
	}
	discard(res)
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		c.warn("heartbeat:"+strconv.Itoa(res.StatusCode), fmt.Sprintf("a heartbeat ping was answered %d", res.StatusCode))
	}
}
