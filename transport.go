package tasalio

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxBody = 5 << 20

type entry struct {
	cat   string
	body  []byte
	seq   uint64
	tries int
	gone  bool
}

// lane is one endpoint's queue. limit is max, halved after each timeout or reset until a request is accepted.
type lane struct {
	path       string
	cats       []string
	max, limit int
	items      []*entry
}

// sender owns the queues and the one policy for what each answer means (SPEC section 15).
type sender struct {
	c                        *Client
	mu                       sync.Mutex
	gate                     chan struct{}
	errs, batch, logs, spans *lane
	lanes                    []*lane
	byCat                    map[string]*lane
	seq                      uint64
	size, maxItems, maxBytes int
	counts                   map[[2]string]int
	until                    map[string]time.Time
	strikes                  map[string]int
	backoff                  map[string]bool // holds of the SDK's own schedule, which an explicit flush lifts
	stopped                  bool
	billed                   bool
	plain                    bool
	lastRep                  time.Time

	// What the SDK cost its host since the last report (client_report.overhead).
	high, requests, bytesRaw, bytesSent int
	initMs                              float64
	costAt                              time.Time

	// Used by one flush at a time, under gate. raw never reaches the transport, which may still be
	// reading a body after RoundTrip returns: each request is sent from bytes of its own.
	raw      bytes.Buffer
	zip      *gzip.Writer
	context  []byte
	resource []byte
}

func newSender(c *Client) *sender {
	s := &sender{c: c, gate: make(chan struct{}, 1), counts: map[[2]string]int{}, until: map[string]time.Time{}, strikes: map[string]int{}, backoff: map[string]bool{},
		maxItems: pick(max(c.o.MaxQueueSize, 0), 10000), maxBytes: pick(max(c.o.MaxQueueBytes, 0), 16<<20)}
	queue := func(path string, most int, cats ...string) *lane {
		if c.o.MaxBatchSize > 0 {
			most = min(most, c.o.MaxBatchSize)
		}
		return &lane{path: path, cats: cats, max: most, limit: most}
	}
	s.errs, s.batch = queue("/v1/errors", 50, "error"), queue("/v1/batch", 1000, "event", "identify")
	s.logs, s.spans = queue("/v1/logs", 1000, "log"), queue("/v1/traces", 1000, "span")
	s.lanes = []*lane{s.errs, s.batch, s.logs, s.spans}
	s.byCat = map[string]*lane{"error": s.errs, "event": s.batch, "identify": s.batch, "log": s.logs, "span": s.spans}
	s.context, _ = json.Marshal(map[string]any{"$lib": lib, "$lib_version": Version, "$spec": specVersion, "release": c.release, "environment": c.environment, "$runtime": "go", "$runtime_version": runtime.Version()})
	s.resource, _ = json.Marshal(otlpAttrs(c.resource()))
	return s
}

func (s *sender) count(reason, cat string, n int) {
	if s == nil || n < 1 || cat == "" {
		return
	}
	if s.c.o.Debug {
		s.c.debug(fmt.Sprintf("dropped %d %s (%s)", n, cat, reason))
	}
	s.mu.Lock()
	s.counts[[2]string{reason, cat}] += n
	s.mu.Unlock()
}

// evict drops a lane's oldest record. Callers hold s.mu.
func (s *sender) evict(l *lane) {
	e := l.items[0]
	l.items[0] = nil
	l.items = l.items[1:]
	s.size -= len(e.body)
	s.counts[[2]string{"queue_overflow", e.cat}]++
}

func oldest(lanes ...*lane) *lane {
	for _, l := range lanes {
		if len(l.items) > 0 {
			return l
		}
	}
	return nil
}

// add queues one record, serialised now so the queue's size in bytes is known. Events, identifies and
// errors share one queue; logs and spans each have their own and never push the others out (SPEC section 16.1).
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
	own := l == s.logs || l == s.spans
	if own && len(l.items) >= s.maxItems {
		s.evict(l)
	} else if !own && len(s.errs.items)+len(s.batch.items) >= s.maxItems {
		s.evict(oldest(s.batch, s.errs))
	}
	for s.size+len(b) > s.maxBytes {
		victim := oldest(s.spans, s.logs)
		if victim == nil && !own {
			victim = oldest(s.batch, s.errs)
		}
		if victim == nil {
			s.counts[[2]string{"queue_overflow", cat}]++
			s.mu.Unlock()
			return false
		}
		s.evict(victim)
	}
	s.seq++
	l.items = append(l.items, &entry{cat: cat, body: b, seq: s.seq})
	s.size += len(b)
	n := len(l.items)
	s.high = max(s.high, len(s.errs.items)+len(s.batch.items)+len(s.logs.items)+len(s.spans.items))
	s.mu.Unlock()
	if n >= s.c.flushAt {
		s.c.poke()
	}
	return true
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
		s.flush(ctx, false)
	}
}

// flush answers whether every record queued at the call was accepted, by the time ctx ends. One the app
// asked for tries again at once what the SDK's own schedule was holding; a wait the server asked for stands.
func (s *sender) flush(ctx context.Context, explicit bool) bool {
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		s.c.debug("flush gave up waiting for the flush before it")
		return false
	}
	defer func() { <-s.gate }()
	s.mu.Lock()
	cut := s.seq
	stopped := s.stopped
	if explicit {
		for cat, own := range s.backoff {
			if own {
				delete(s.until, cat)
			}
		}
		clear(s.backoff)
	}
	s.mu.Unlock()
	if stopped {
		return false
	}
	ok := true
	for _, l := range s.lanes {
		if !s.drain(ctx, l, cut) {
			ok = false
		}
	}
	s.sendReport(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	return ok && !s.stopped
}

func (s *sender) held(cats []string) bool {
	if len(s.until) == 0 {
		return false
	}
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

// drain sends a lane's records up to the one numbered cut, oldest first.
func (s *sender) drain(ctx context.Context, l *lane, cut uint64) bool {
	limit, failed := l.limit, false
	for ctx.Err() == nil {
		s.mu.Lock()
		if s.stopped || s.held(l.cats) {
			s.mu.Unlock()
			break
		}
		var chunk []*entry
		size := 0
		for _, e := range l.items {
			if e.seq > cut || len(chunk) == limit || len(chunk) > 0 && size+len(e.body) >= maxBody-4096 {
				break
			}
			if chunk == nil {
				chunk = make([]*entry, 0, min(len(l.items), limit))
			}
			chunk = append(chunk, e)
			size += len(e.body)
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
		limit = l.limit
		if out == split {
			limit = len(chunk) / 2
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !failed && (len(l.items) == 0 || l.items[0].seq > cut)
}

func (s *sender) remove(l *lane, chunk []*entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range chunk {
		e.gone = true
	}
	kept := l.items[:0]
	for _, e := range l.items {
		if e.gone {
			s.size -= len(e.body)
		} else {
			kept = append(kept, e)
		}
	}
	clear(l.items[len(kept):])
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
	s.size = 0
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

// body builds one request's body in the sender's own buffer, which the next call reuses.
func (s *sender) body(l *lane, chunk []*entry) ([]byte, map[[2]string]int) {
	b := &s.raw
	if b.Reset(); b.Cap() > 1<<20 {
		*b = bytes.Buffer{}
	}
	list := func(identify bool) {
		b.WriteByte('[')
		first := true
		for _, e := range chunk {
			if (e.cat == "identify") != identify {
				continue
			}
			if !first {
				b.WriteByte(',')
			}
			first = false
			b.Write(e.body)
		}
		b.WriteByte(']')
	}
	switch l {
	case s.logs:
		fmt.Fprintf(b, `{"resourceLogs":[{"resource":{"attributes":%s},"scopeLogs":[{"scope":{"name":%q,"version":%q},"logRecords":`, s.resource, lib, Version)
		list(false)
		b.WriteString("}]}]}")
		return b.Bytes(), nil
	case s.spans:
		fmt.Fprintf(b, `{"resourceSpans":[{"resource":{"attributes":%s},"scopeSpans":[{"scope":{"name":%q,"version":%q},"spans":`, s.resource, lib, Version)
		list(false)
		b.WriteString("}]}]}")
		return b.Bytes(), nil
	case s.errs:
		b.WriteString(`{"errors":`)
	default:
		b.WriteString(`{"batch":`)
	}
	list(false)
	for _, e := range chunk {
		if e.cat == "identify" {
			b.WriteString(`,"identify":`)
			list(true)
			break
		}
	}
	b.WriteString(`,"context":`)
	b.Write(s.context)
	b.WriteString(`,"sent_at":"`)
	b.WriteString(stamp(time.Time{}))
	b.WriteByte('"')
	taken := s.snapshot()
	report := map[string]any{}
	if taken != nil {
		var discarded []map[string]any
		for k, n := range taken {
			discarded = append(discarded, map[string]any{"reason": k[0], "category": k[1], "quantity": n})
		}
		report["discarded"] = discarded
	}
	if cost := s.cost(); cost != nil {
		report["overhead"] = cost
	}
	if len(report) > 0 {
		rep, _ := json.Marshal(report)
		b.WriteString(`,"client_report":`)
		b.Write(rep)
	}
	b.WriteByte('}')
	return b.Bytes(), taken
}

// cost is the overhead to report, at most once a minute: it rides on a request that carries records anyway.
func (s *sender) cost() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.costAt) < time.Minute {
		return nil
	}
	cost := map[string]any{"queue_high_water": s.high, "requests": s.requests, "bytes_raw": s.bytesRaw, "bytes_sent": s.bytesSent}
	if s.costAt.IsZero() {
		cost["init_ms"] = math.Round(s.initMs*1000) / 1000
	}
	s.costAt, s.high, s.requests, s.bytesRaw, s.bytesSent = time.Now(), 0, 0, 0, 0
	return cost
}

func (s *sender) sendReport(ctx context.Context) {
	s.mu.Lock()
	skip := s.stopped || len(s.counts) == 0 || s.held([]string{"event", "identify"})
	s.mu.Unlock()
	if skip {
		return
	}
	body, taken := s.body(s.batch, nil)
	if status, resp, h, _ := s.post(ctx, "/v1/batch", body); decide(s.batch.cats, status, resp, h).action == "drop" && status < 300 {
		s.commit(taken)
	}
}

// post makes one attempt. RequestTimeoutMs is its one deadline: compressing, resolving the name, connecting,
// the upload and the whole answer. Status 0 means no answer; cut says the request was under way when it
// timed out or the connection reset, not refused before it. A reused connection that dies before any
// answer is replaced and the request sent once more, by the transport, inside the same deadline.
func (s *sender) post(ctx context.Context, path string, body []byte) (status int, resp map[string]any, h http.Header, cut bool) {
	defer func() {
		if p := recover(); p != nil {
			s.c.warn("transport", fmt.Sprintf("the transport panicked: %v", p))
			status = 0
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithValue(ctx, internalKey{}, true), s.c.timeout)
	defer cancel()
	// An Idempotency-Key with no value is not sent; it tells net/http the POST is safe to send again.
	header := http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + s.c.key}, "User-Agent": {userAgent}, "Idempotency-Key": {}}
	plain := len(body)
	defer func() {
		s.mu.Lock()
		s.requests, s.bytesRaw, s.bytesSent = s.requests+1, s.bytesRaw+plain, s.bytesSent+len(body)
		s.mu.Unlock()
	}()
	if len(body) <= 1024 || s.plain {
		body = bytes.Clone(body)
	} else {
		packed := bytes.NewBuffer(make([]byte, 0, len(body)/4))
		if s.zip == nil {
			s.zip = gzip.NewWriter(packed)
		} else {
			s.zip.Reset(packed)
		}
		s.zip.Write(body)
		s.zip.Close()
		body = packed.Bytes()
		header.Set("Content-Encoding", "gzip")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.c.host+path, bytes.NewReader(body))
	if err != nil {
		s.c.warn("host", "the host is not a URL: "+s.c.host)
		return 0, nil, nil, false
	}
	req.Header = header
	res, err := s.c.rt.RoundTrip(req)
	if err != nil {
		s.c.debug("send failed: " + err.Error())
		var dns *net.DNSError
		var op *net.OpError
		return 0, nil, nil, !errors.As(err, &dns) && !(errors.As(err, &op) && op.Op == "dial")
	}
	defer discard(res)
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<16))
	if err != nil {
		s.c.debug("the answer never finished: " + err.Error())
		return 0, nil, nil, true
	}
	_ = json.Unmarshal(raw, &resp)
	if s.c.o.Debug {
		s.c.debug(fmt.Sprintf("%s answered %d", path, res.StatusCode))
	}
	return res.StatusCode, resp, res.Header, false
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
	network bool    // a retry that is not the server's doing: wait five minutes and spend none of the retry budget
	local   bool    // the wait is the SDK's own floor, not a header's
	cats    []string
	billing bool
}

// longest is the longest wait a header may ask for; only a monthly cap holds longer.
const longest, longestCap = 3600, 21600

// decide maps one answer to what to do with the request that got it (fixtures/responses.json).
func decide(cats []string, status int, resp map[string]any, h http.Header) decision {
	code, _ := resp["error"].(string)
	if code == "" {
		code, _ = resp["message"].(string)
	}
	d := decision{code: code, cats: cats}
	_, enveloped := resp["error"]
	html := strings.HasPrefix(strings.ToLower(strings.TrimSpace(h.Get("Content-Type"))), "text/html")
	switch {
	case status >= 300 && status < 400:
		d.action = "shutdown"
	case status == 403 && !html && (slices.Contains(cats, "log") || slices.Contains(cats, "span")):
		// OTLP refuses with 403 for the monthly caps, a full disk and a key without the otlp scope, all of which can end.
		d.action, d.wait, d.cats = "hold", longest, []string{"log", "span"}
	case html, (status == 401 || status == 403) && !enveloped:
		// Ingest never answers HTML, and refuses a key only in its own JSON: this is a portal or a proxy.
		d.action, d.network = "retry", true
	case status >= 200 && status < 300:
		d.action = "drop"
	case status == 401 || status == 403:
		d.action = "shutdown"
	case status == 400 && strings.Contains(strings.ToLower(code), "gzip"):
		d.action = "degrade"
	case status == 413:
		d.action = "split"
	case status == 429:
		d.action, d.wait = "hold", min(retryAfter(h), longest)
		if n, names, ok := strings.Cut(h.Get("X-RateLimit-Categories"), ":"); ok {
			if secs, _ := strconv.ParseFloat(strings.TrimSpace(n), 64); secs > 0 {
				d.wait = min(secs, longest)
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
		if d.billing = strings.Contains(code, "monthly") && strings.Contains(code, "cap_exceeded"); d.billing {
			if d.wait = retryAfter(h); d.wait <= 0 || d.wait > longestCap {
				d.wait = longestCap
			}
		}
	case status >= 400 && status < 500 && status != 408:
		d.action = "drop"
	default:
		d.action, d.wait = "retry", min(retryAfter(h), longest)
		if (status == 503 || status == 408) && d.wait == 0 {
			// Ingest's own 503 asks for ten seconds; the floor is the SDK's, so an explicit flush lifts it.
			d.wait, d.local = 10, true
		}
	}
	return d
}

// send delivers one chunk and acts on the answer. bad is true when a record was refused.
func (s *sender) send(ctx context.Context, l *lane, chunk []*entry) (out outcome, bad bool) {
	body, taken := s.body(l, chunk)
	for attempt := 0; ; attempt++ {
		status, resp, h, cut := s.post(ctx, l.path, body)
		// Close giving up is not the request's failure; a flush's own deadline cutting it is.
		if status == 0 && errors.Is(ctx.Err(), context.Canceled) {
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
			l.limit = l.max
			s.mu.Lock()
			for _, cat := range l.cats {
				delete(s.until, cat)
				delete(s.strikes, cat)
				delete(s.backoff, cat)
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
			for _, cat := range d.cats {
				delete(s.backoff, cat)
			}
			s.mu.Unlock()
			s.c.debug(fmt.Sprintf("%s answered %d; %v held", l.path, status, d.cats))
			if first {
				s.c.error("billing", "the monthly cap was reached ("+d.code+"); sending pauses and is retried every six hours at most")
			}
			return wait, false
		}
		if d.network {
			s.mu.Lock()
			for _, cat := range l.cats {
				s.until[cat] = time.Now().Add(5 * time.Minute)
				delete(s.backoff, cat)
			}
			s.mu.Unlock()
			time.AfterFunc(5*time.Minute, s.c.poke)
			s.c.warn("not-ingest:"+l.path, fmt.Sprintf("%s was answered by something that is not Tasalio (%d): a proxy or a sign-in page. The records are kept and sent again in five minutes", l.path, status))
			return wait, false
		}
		if cut {
			l.limit = max(1, l.limit/2)
		}
		// A server error with no wait of its own is tried again at once, twice; no answer at all waits for the schedule.
		if status != 0 && d.wait == 0 && attempt < 2 && room(ctx, time.Second) {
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
		for _, cat := range l.cats {
			s.backoff[cat] = d.wait == 0 || d.local
		}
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
		server := time.Duration(min(secs, longestCap) * float64(time.Second))
		d := sched
		if server > 0 && !floor {
			d = server
		} else if floor {
			d = max(server, sched)
		}
		if until := time.Now().Add(d); until.After(s.until[cat]) {
			s.until[cat] = until
			time.AfterFunc(d, s.c.poke)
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
