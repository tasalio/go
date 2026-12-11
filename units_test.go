package tasalio

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fixture(t *testing.T, name string, v any) {
	b, err := os.ReadFile("spec/fixtures/" + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}

func TestSampling(t *testing.T) {
	var f struct {
		Cases []struct {
			Unit string
			Hash float64
		}
	}
	fixture(t, "sampling.json", &f)
	for _, c := range f.Cases {
		if got := fnv(c.Unit); math.Abs(got-c.Hash) > 1e-12 {
			t.Errorf("fnv(%q) = %v, want %v", c.Unit, got, c.Hash)
		}
	}
}

func TestTraits(t *testing.T) {
	var f struct {
		Cases []struct {
			Name string
			In   map[string]any
			Out  struct {
				Set, SetOnce map[string]string
				Unset        []string
				Drops        []traitDrop
			}
		}
	}
	fixture(t, "traits.json", &f)
	big := regexp.MustCompile(`^<<(\d+) x( quoted)?>>$`)
	expand := func(s string) string {
		if m := big.FindStringSubmatch(s); m != nil {
			n, _ := strconv.Atoi(m[1])
			s = strings.Repeat("x", n)
			if m[2] != "" {
				s = strconv.Quote(s)
			}
		}
		return s
	}
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			in := func(k string) map[string]any {
				m, _ := c.In[k].(map[string]any)
				for k, v := range m {
					if s, ok := v.(string); ok {
						m[k] = expand(s)
					}
				}
				return m
			}
			unset, _ := c.In["$unset"].([]any)
			set, once, un, drops := parseTraits(in("$set"), in("$set_once"), unset)
			encode := func(m map[string]any) map[string]string {
				out := map[string]string{}
				for k, v := range m {
					b, _ := json.Marshal(v)
					out[k] = string(b)
				}
				return out
			}
			want := c.Out
			for k, v := range want.Set {
				want.Set[k] = expand(v)
			}
			if !reflect.DeepEqual(encode(set), want.Set) || !reflect.DeepEqual(encode(once), want.SetOnce) || fmt.Sprint(un) != fmt.Sprint(want.Unset) {
				t.Errorf("got %v %v %v, want %v %v %v", encode(set), encode(once), un, want.Set, want.SetOnce, want.Unset)
			}
			key := func(d []traitDrop) []string {
				var out []string
				for _, x := range d {
					out = append(out, x.Key+"/"+x.Code)
				}
				sort.Strings(out)
				return out
			}
			if fmt.Sprint(key(drops)) != fmt.Sprint(key(want.Drops)) {
				t.Errorf("drops %v, want %v", key(drops), key(want.Drops))
			}
		})
	}
}

func TestResponses(t *testing.T) {
	var f struct {
		Cases []struct {
			Name, Endpoint, Action, Degrade, Fault string
			Status                                 int
			Body                                   any
			Headers                                map[string]string
			Wait                                   any
			Categories                             []string
			Billing                                bool
		}
	}
	fixture(t, "responses.json", &f)
	date := regexp.MustCompile(`^<<now\+(\d+)s as HTTP-date>>$`)
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			cats := []string{"event", "identify"}
			if c.Endpoint == "/v1/errors" {
				cats = []string{"error"}
			}
			h := http.Header{}
			for k, v := range c.Headers {
				if m := date.FindStringSubmatch(v); m != nil {
					n, _ := strconv.Atoi(m[1])
					v = time.Now().Add(time.Duration(n) * time.Second).UTC().Format(http.TimeFormat)
				}
				h.Set(k, v)
			}
			if c.Fault != "" {
				fault(t, c.Fault, c.Status, c.Wait)
				return
			}
			body, _ := c.Body.(map[string]any)
			d := decide(cats, c.Status, body, h)
			if d.action != c.Action {
				t.Fatalf("action %s, want %s", d.action, c.Action)
			}
			switch w := c.Wait.(type) {
			case float64:
				if math.Abs(d.wait-w) > 1.5 {
					t.Errorf("wait %v, want %v", d.wait, w)
				}
			case string:
				if d.wait != 0 || d.network != (w == "network") {
					t.Errorf("wait %v, network %v, want %s", d.wait, d.network, w)
				}
			}
			if c.Categories != nil && c.Action == "hold" && fmt.Sprint(d.cats) != fmt.Sprint(c.Categories) {
				t.Errorf("categories %v, want %v", d.cats, c.Categories)
			}
			if d.billing != c.Billing {
				t.Errorf("billing %v, want %v", d.billing, c.Billing)
			}
		})
	}
}

func TestPrivacy(t *testing.T) {
	var f struct {
		Cases []struct {
			Name, Kind, Capability     string
			SendDefaultPii             bool
			RedactedKeys, RedactValues []string
			In, Out                    json.RawMessage
			Filtered                   bool
			Framework                  any
		}
	}
	fixture(t, "privacy.json", &f)
	for _, tc := range f.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if !capabilities[tc.Capability] {
				t.Skip("capability " + tc.Capability)
			}
			if tc.Framework != nil {
				t.Skip("a framework filter list: no Go framework has one, so Go ships no such adapter")
			}
			var in, out any
			json.Unmarshal(tc.In, &in)
			json.Unmarshal(tc.Out, &out)
			c := New(Options{Key: "tsl_sk_x", Host: "https://ingest.test", Transport: &mock{hang: true}, HandleSignals: Ptr(false),
				SendDefaultPii: tc.SendDefaultPii, RedactedKeys: tc.RedactedKeys, RedactValues: tc.RedactValues})
			defer c.Close(0)
			var got any
			switch tc.Kind {
			case "text":
				got = c.redactText(in.(string))
			case "key":
				got, out = c.redacted(in.(string)), tc.Filtered
			case "headers":
				r := &http.Request{Method: "GET", Header: http.Header{}}
				for k, v := range in.(map[string]any) {
					r.Header.Set(k, v.(string))
				}
				lower := func(m map[string]any) map[string]any {
					l := map[string]any{}
					for k, v := range m {
						l[strings.ToLower(k)] = v
					}
					return l
				}
				sent := c.scrub(true).request(c.request(c.snapshot(r), "")).(map[string]any)
				got, out = lower(sent["headers"].(map[string]any)), lower(out.(map[string]any))
			case "path":
				got = (&Client{}).request(&request{path: in.(string)}, "")["url"]
			default:
				got = reduceURL(in.(string))
			}
			if !reflect.DeepEqual(got, out) {
				t.Errorf("got %v\nwant %v", got, out)
			}
		})
	}
}

// fault plays one of the mock ingest's fault modes on a real socket: the row's status is what the SDK
// sees, and nothing but an immediate retry on a new connection gets the record through.
func fault(t *testing.T, mode string, status int, wait any) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	const accepted = "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
	var conns atomic.Int64
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n := conns.Add(1)
			go func() {
				defer conn.Close()
				in := bufio.NewReader(conn)
				read := func() bool {
					req, err := http.ReadRequest(in)
					if err != nil {
						return false
					}
					io.Copy(io.Discard, req.Body)
					return req.URL.Path != "/v1/config"
				}
				for {
					if mode == "slow-accept" {
						<-done
						return
					}
					record := read()
					switch {
					case !record:
						if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}"); err != nil {
							return
						}
						continue
					case mode == "hang":
						<-done
					case mode == "reset":
						conn.(*net.TCPConn).SetLinger(0)
					case mode == "garbage":
						io.WriteString(conn, "\x00\x7fnot http at all\r\n\r\n")
					case mode == "drip":
						for _, b := range []byte(accepted) {
							conn.Write([]byte{b})
							select {
							case <-done:
								return
							case <-time.After(40 * time.Millisecond):
							}
						}
					case mode == "headers-then-stall":
						io.WriteString(conn, "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
						<-done
					case mode == "close-idle-sockets" && n == 1:
						// The first record is taken; the next one on this connection gets no answer, as a socket a NAT dropped gives none.
						io.WriteString(conn, accepted)
						read()
					default:
						io.WriteString(conn, accepted)
						continue
					}
					return
				}
			}()
		}
	}()
	c := New(Options{Key: "tsl_sk_x", Host: "http://" + ln.Addr().String(), RequestTimeoutMs: 300, HandleSignals: Ptr(false), Logger: slog.New(slog.DiscardHandler)})
	defer c.Close(time.Millisecond)
	<-c.configLoaded
	ctx := context.Background()
	if mode == "close-idle-sockets" {
		c.Track(ctx, "first", nil)
		if !c.Flush(0) {
			t.Fatal("the first record was not accepted")
		}
	}
	c.Track(ctx, "kept", nil)
	start := time.Now()
	got := c.q.flush(ctx, false)
	if took := time.Since(start); took > 1500*time.Millisecond {
		t.Errorf("the request took %s with a deadline of 300ms and two quick retries", took)
	}
	c.q.mu.Lock()
	held, left := c.q.held([]string{"event"}), len(c.q.batch.items)
	c.q.mu.Unlock()
	if wait == 0.0 {
		if !got || held || left != 0 {
			t.Errorf("flush %v, held %v, %d left: want the record sent again at once on a new connection", got, held, left)
		}
		return
	}
	if got || !held || left != 1 {
		t.Errorf("flush %v, held %v, %d left: want the record kept and the lane held on the local schedule", got, held, left)
	}
}

func TestRelease(t *testing.T) {
	var f struct {
		Cases []struct {
			Name    string
			Env     map[string]string
			Options struct{ Release string }
			Release string
		}
	}
	fixture(t, "release.json", &f)
	for _, tc := range f.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if got := pick(tc.Options.Release, detectRelease(func(name string) string { return tc.Env[name] })); got != tc.Release {
				t.Errorf("release %q, want %q", got, tc.Release)
			}
		})
	}
}

// A prefilter may only rule a pattern out where the pattern itself finds nothing.
func TestPrefiltersFollowTheContract(t *testing.T) {
	names := map[string]bool{}
	for _, p := range valuePatterns {
		names[p.name] = true
	}
	for name := range rulesOut {
		if !names[name] {
			t.Errorf("a prefilter is written for %s, which contracts/redact-patterns.json no longer has", name)
		}
	}
	var f struct {
		Cases []struct{ Kind, In json.RawMessage }
	}
	fixture(t, "privacy.json", &f)
	raw, _ := os.ReadFile("spec/fixtures/redaction.json")
	texts := regexp.MustCompile(`"[^"]{8,}"`).FindAllString(string(raw), -1)
	for _, c := range f.Cases {
		var in string
		if json.Unmarshal(c.In, &in) == nil {
			texts = append(texts, in)
		}
	}
	for _, text := range texts {
		for _, p := range valuePatterns {
			if out := rulesOut[p.name]; out != nil && out(text) && p.re.MatchString(text) {
				t.Errorf("the prefilter for %s rules out %q, which the pattern matches", p.name, text)
			}
		}
	}
}

func TestOTLPValues(t *testing.T) {
	got, _ := json.Marshal(otlpAttrs(map[string]any{"s": "x", "i": 7, "f": 1.5, "b": true, "n": nil, "l": []any{"a", 1}, "m": map[string]any{"k": false}}))
	want := `[{"key":"b","value":{"boolValue":true}},{"key":"f","value":{"doubleValue":1.5}},{"key":"i","value":{"intValue":"7"}},` +
		`{"key":"l","value":{"arrayValue":{"values":[{"stringValue":"a"},{"intValue":"1"}]}}},` +
		`{"key":"m","value":{"kvlistValue":{"values":[{"key":"k","value":{"boolValue":false}}]}}},{"key":"n","value":{}},{"key":"s","value":{"stringValue":"x"}}]`
	if string(got) != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func scripted1(t *testing.T, o Options, script ...scripted) (*Client, *[]wire) {
	sent := &[]wire{}
	o.Key, o.Host, o.HandleSignals, o.FlushIntervalMs = "tsl_sk_x", "https://ingest.test", Ptr(false), 600000
	o.Transport = &mock{client: "default", script: &script, sent: sent, config: map[string]any{}}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	c := New(o)
	<-c.configLoaded
	t.Cleanup(func() { c.Close(time.Millisecond) })
	return c, sent
}

func queued(c *Client) (errs, events, logs, spans int) {
	c.q.mu.Lock()
	defer c.q.mu.Unlock()
	return len(c.q.errs.items), len(c.q.batch.items), len(c.q.logs.items), len(c.q.spans.items)
}

func TestQueueCaps(t *testing.T) {
	kb := map[string]any{"pad": strings.Repeat("x", 1000)}
	t.Run("bytes go oldest span, then log, then event, and an error last", func(t *testing.T) {
		c, _ := scripted1(t, Options{MaxQueueBytes: 4500, FlushAt: 1 << 30})
		for _, cat := range []string{"error", "event", "log", "span"} {
			c.q.add(cat, kb)
		}
		for i, want := range [][4]int{{1, 2, 1, 0}, {1, 3, 0, 0}, {1, 3, 0, 0}, {1, 3, 0, 0}} {
			c.q.add("event", kb)
			e, ev, l, s := queued(c)
			if got := [4]int{e, ev, l, s}; got != want {
				t.Fatalf("after %d more events the queue holds errors, events, logs, spans %v, want %v", i+1, got, want)
			}
		}
		if c.q.add("log", kb) {
			t.Error("a log with no log or span to push out was queued in place of an event")
		}
		for range 4 {
			c.q.add("error", kb)
		}
		if e, ev, _, _ := queued(c); e != 4 || ev != 0 {
			t.Errorf("errors pushed out %d events and kept %d errors, want every event gone before the first error", 3-ev, e)
		}
		if c.q.size > 4500 {
			t.Errorf("the queue holds %d bytes past a cap of 4500", c.q.size)
		}
	})
	t.Run("logs and spans have queues of their own", func(t *testing.T) {
		c, _ := scripted1(t, Options{MaxQueueSize: 3, FlushAt: 1 << 30})
		for range 3 {
			c.q.add("event", kb)
		}
		for range 5 {
			c.q.add("log", kb)
			c.q.add("span", kb)
		}
		c.q.add("error", kb)
		if e, ev, l, s := queued(c); e != 1 || ev != 2 || l != 3 || s != 3 {
			t.Errorf("the queue holds %d errors, %d events, %d logs, %d spans; want 1, 2, 3, 3", e, ev, l, s)
		}
	})
}

func TestABatchHalvesAfterATimeoutAndReturnsOnceAccepted(t *testing.T) {
	c, sent := scripted1(t, Options{MaxBatchSize: 8, FlushAt: 1 << 30}, scripted{Status: 0}, scripted{Status: 0}, scripted{Status: 0})
	for range 8 {
		c.Track(context.Background(), "e", nil)
	}
	for _, want := range []int{4, 2, 1} {
		if c.Flush(0) || c.q.batch.limit != want {
			t.Fatalf("after a failed attempt the next batch is %d records, want %d", c.q.batch.limit, want)
		}
	}
	if !c.Flush(0) || c.q.batch.limit != 8 {
		t.Errorf("after an accepted request the batch is %d records, want 8 again", c.q.batch.limit)
	}
	var sizes []int
	for _, w := range *sent {
		sizes = append(sizes, len(anyList(anyMap(w.body)["batch"])))
		if _, ok := anyMap(w.body)["sent_at"].(string); !ok {
			t.Error("a batch went without sent_at")
		}
	}
	if cost := anyMap(anyMap(anyMap((*sent)[0].body)["client_report"])["overhead"]); cost["queue_high_water"] != 8.0 || cost["init_ms"] == nil {
		t.Errorf("the first request reports an overhead of %v, want the 8 records that waited and the time Init took", cost)
	}
	if fmt.Sprint(sizes) != "[8 4 2 1 7]" {
		t.Errorf("batches of %v records, want [8 4 2 1 7]", sizes)
	}
}

// The same sockets on every OS: a reset and a timeout halve the batch, a refused connection does not.
func TestABatchHalvesAfterARealResetOrTimeoutAndNotARefusal(t *testing.T) {
	serve := func(h http.HandlerFunc) string {
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		return s.URL
	}
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	for _, tc := range []struct {
		name      string
		host      string
		timeoutMs int
		want      int
	}{
		{"reset", serve(func(w http.ResponseWriter, r *http.Request) {
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.(*net.TCPConn).SetLinger(0)
				conn.Close()
			}
		}), 5000, 4},
		{"timeout", serve(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if r.URL.Path != "/v1/config" {
				<-r.Context().Done()
			}
		}), 300, 4},
		{"refused", gone.URL, 5000, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(Options{Key: "tsl_sk_x", Host: tc.host, MaxBatchSize: 8, FlushAt: 1 << 30, FlushIntervalMs: 600000, RequestTimeoutMs: tc.timeoutMs,
				HandleSignals: Ptr(false), Logger: slog.New(slog.DiscardHandler)})
			t.Cleanup(func() { c.Close(time.Millisecond) })
			for range 8 {
				c.Track(context.Background(), "e", nil)
			}
			if c.Flush(10*time.Second) || c.q.batch.limit != tc.want {
				t.Errorf("after a %s the next batch is %d records, want %d", tc.name, c.q.batch.limit, tc.want)
			}
		})
	}
}

// Windows' clock moves in steps of up to 15.6 ms, so an Init quicker than one step measures 0.
func TestTheTimeInitTookIsReportedWhenItMeasuresZero(t *testing.T) {
	c, sent := scripted1(t, Options{})
	c.q.initMs = 0
	c.Track(context.Background(), "e", nil)
	c.Flush(0)
	c.Track(context.Background(), "e", nil)
	c.Flush(0)
	overhead := func(i int) map[string]any {
		return anyMap(anyMap(anyMap((*sent)[i].body)["client_report"])["overhead"])
	}
	if len(*sent) != 2 {
		t.Fatalf("%d requests, want 2", len(*sent))
	}
	if got, ok := overhead(0)["init_ms"]; !ok || got != 0.0 {
		t.Errorf("the first request reports init_ms %v, want 0", got)
	}
	if overhead(1) != nil {
		t.Errorf("init_ms is reported once; the second request carries %v", overhead(1))
	}
}

func TestOneErrorShapeIsSentMaxErrorsPerMinuteTimes(t *testing.T) {
	c, sent := scripted1(t, Options{MaxErrorsPerMinute: 3})
	for i := range 5 {
		c.CaptureException(context.Background(), errors.New("boom"), Call{UserID: "user_" + strconv.Itoa(i)})
	}
	c.Flush(0)
	r := &run{sent: *sent}
	if got := len(r.items("", "/v1/errors", "item")); got != 3 {
		t.Errorf("%d occurrences sent, want 3", got)
	}
	if !strings.Contains((*sent)[len(*sent)-1].raw+(*sent)[0].raw, `"reason":"ratelimit"`) {
		t.Error("the occurrences past the valve were not counted as ratelimit")
	}
}

func TestACrawlerMakesNoSpanAndItsErrorsAreKept(t *testing.T) {
	c, sent := scripted1(t, Options{})
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Googlebot/2.1)")
	c.Serve(req, nil, func(r *http.Request) int {
		c.CaptureMessage(r.Context(), "seen by a crawler")
		return 200
	})
	c.Flush(0)
	r := &run{sent: *sent}
	if spans, errs := len(r.items("", "/v1/traces", "item")), len(r.items("", "/v1/errors", "item")); spans != 0 || errs != 1 {
		t.Errorf("a crawler's request sent %d spans and %d errors, want 0 and 1", spans, errs)
	}
}

func TestATraceHeaderTheAppSetIsKept(t *testing.T) {
	c, _ := scripted1(t, Options{TracePropagationTargets: []string{"api.test"}})
	var got http.Header
	rt := c.RoundTripper(roundTrip(func(r *http.Request) (*http.Response, error) {
		got = r.Header
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}))
	req := httptest.NewRequest("GET", "https://api.test/x", nil).WithContext(c.EnterScope(context.Background()))
	req.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	req.Header.Set("baggage", "team=checkout")
	rt.RoundTrip(req)
	if len(got.Values("traceparent")) != 1 || got.Get("traceparent") != "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" || got.Get("baggage") != "team=checkout" {
		t.Errorf("the app's own trace headers were changed: %v %v", got.Values("traceparent"), got.Values("baggage"))
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOneFailureCapturedAtTwoSitesIsOneShape(t *testing.T) {
	at := func(fn string) map[string]any {
		return map[string]any{"type": "*errors.errorString", "value": "ledger down", "stack": []map[string]any{{"function": fn}}}
	}
	if shapeOf(at("handler"), true) != shapeOf(at("adapter"), true) {
		t.Error("an error with no stack of its own has a shape per place it was captured")
	}
	if shapeOf(at("charge"), false) == shapeOf(at("refund"), false) {
		t.Error("errors raised in two functions share a shape")
	}
}

func TestAnExplicitFlushLiftsOnlyTheSDKsOwnWait(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers map[string]string
		lifted  bool
	}{{"a bare 503", nil, true}, {"a 503 with Retry-After", map[string]string{"Retry-After": "10"}, false}} {
		t.Run(tc.name, func(t *testing.T) {
			c, sent := scripted1(t, Options{}, scripted{Status: 503, Headers: tc.headers})
			c.Track(context.Background(), "a", nil)
			if c.Flush(0) {
				t.Fatal("a 503 was taken as accepted")
			}
			if c.Flush(0) != tc.lifted || len(*sent) != map[bool]int{true: 2, false: 1}[tc.lifted] {
				t.Errorf("the second flush sent %d requests in all; want the wait lifted: %v", len(*sent), tc.lifted)
			}
		})
	}
}

func TestARefusedConnectionKeepsTheBatchSize(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	host := "http://" + ln.Addr().String()
	ln.Close()
	c := New(Options{Key: "tsl_sk_x", Host: host, HandleSignals: Ptr(false), FlushIntervalMs: 600000, MaxBatchSize: 8, Logger: slog.New(slog.DiscardHandler)})
	defer c.Close(time.Millisecond)
	c.Track(context.Background(), "a", nil)
	if c.Flush(0) || c.q.batch.limit != 8 {
		t.Errorf("after a refused connection the batch is %d records, want 8: nothing was under way to time out", c.q.batch.limit)
	}
}

func TestTheSpecVersionSentIsTheVendoredOne(t *testing.T) {
	b, err := os.ReadFile("spec/VERSION")
	if err != nil || strings.TrimSpace(string(b)) != specVersion {
		t.Errorf("$spec is %s, the vendored spec is %s", specVersion, b)
	}
}

// errorsSent are the /v1/errors items sent so far.
func errorsSent(sent *[]wire) []map[string]any {
	var out []map[string]any
	for _, w := range *sent {
		for _, e := range anyList(anyMap(w.body)["errors"]) {
			out = append(out, anyMap(e))
		}
	}
	return out
}

func TestABackgroundFlushCutByItsDeadlineHalvesTheBatch(t *testing.T) {
	c, _ := scripted1(t, Options{MaxBatchSize: 8, FlushAt: 1 << 30, ShutdownTimeoutMs: 50}, scripted{Status: 0, DelayMs: 10000})
	for range 8 {
		c.Track(context.Background(), "e", nil)
	}
	c.q.background(false)
	if c.q.batch.limit != 4 {
		t.Errorf("after a background request cut by its deadline the batch is %d records, want 4", c.q.batch.limit)
	}
}

func TestAnErrorKeepsTheHeadersTheRequestCameWith(t *testing.T) {
	c, sent := scripted1(t, Options{RequestHeaders: []string{"x-team"}})
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Team", "checkout")
	ctx := c.ScopeFromRequest(r)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			r.Header.Set("X-Team", "billing")
		}
	}()
	c.CaptureException(ctx, errors.New("boom"))
	<-done
	c.Flush(0)
	if got := anyMap(anyMap(errorsSent(sent)[0]["request"])["headers"])["X-Team"]; got != "checkout" {
		t.Errorf("the error's request carries X-Team %v, want the incoming checkout", got)
	}
}

func TestAFrameworkContextReusedAfterTheRequestLeavesItsRouteAlone(t *testing.T) {
	c, sent := scripted1(t, Options{})
	route := "/orders/:id"
	var late context.Context
	c.Serve(httptest.NewRequest("GET", "/orders/7", nil), func() string { return route }, func(r *http.Request) int {
		late = r.Context()
		return 200
	})
	route = "/another/request"
	c.WithScope(late, func(ctx context.Context) error { c.CaptureException(ctx, errors.New("later")); return nil })
	c.Flush(0)
	if got := anyMap(errorsSent(sent)[0]["context"])["$route"]; got != "/orders/:id" {
		t.Errorf("an error after the request names the route %v, want /orders/:id", got)
	}
}

func TestABodyStaysIntactWhileTheTransportStillReadsIt(t *testing.T) {
	var first io.Reader
	var got []byte
	c := New(Options{Key: "tsl_sk_x", Host: "https://ingest.test", HandleSignals: Ptr(false), FlushIntervalMs: 600000, Logger: slog.New(slog.DiscardHandler),
		Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/v1/batch" {
				if first == nil {
					first = r.Body
				} else {
					got, _ = io.ReadAll(first)
				}
			}
			return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		})})
	defer c.Close(time.Millisecond)
	c.Track(context.Background(), "first_event", nil)
	c.Flush(0)
	c.Track(context.Background(), "other_event", nil)
	c.Flush(0)
	if !strings.Contains(string(got), "first_event") {
		t.Errorf("the first request's body changed under the transport: %s", got)
	}
}

func TestAnOTLP403HoldsLogsAndSpansAndNothingElse(t *testing.T) {
	c, sent := scripted1(t, Options{}, scripted{Endpoint: "/v1/logs", Status: 403, Body: map[string]any{}})
	c.Logger().Info("hello")
	c.Track(context.Background(), "e", nil)
	c.Flush(0)
	c.q.mu.Lock()
	logs, spans := time.Until(c.q.until["log"]), time.Until(c.q.until["span"])
	stopped := c.q.stopped
	c.q.mu.Unlock()
	if stopped || logs < 59*time.Minute || spans < 59*time.Minute {
		t.Errorf("after an OTLP 403: stopped %v, logs held %v, spans held %v; want an hour's hold of both and no stop", stopped, logs, spans)
	}
	events := 0
	for _, w := range *sent {
		if w.path == "/v1/batch" {
			events++
		}
	}
	if events != 1 {
		t.Errorf("%d event requests after an OTLP 403, want 1", events)
	}
}

func TestAPublishableKeySendsNoOTLP(t *testing.T) {
	sent := &[]wire{}
	c := New(Options{Key: "tsl_pk_x", Host: "https://ingest.test", HandleSignals: Ptr(false), FlushIntervalMs: 600000, Logger: slog.New(slog.DiscardHandler),
		Transport: &mock{client: "default", script: &[]scripted{}, sent: sent, config: map[string]any{}}})
	defer c.Close(time.Millisecond)
	ctx := c.EnterScope(context.Background())
	c.Logger().InfoContext(ctx, "hello")
	c.StartSpan(ctx, "work", func(context.Context) error { return nil })
	c.Flush(0)
	for _, w := range *sent {
		if w.path == "/v1/logs" || w.path == "/v1/traces" {
			t.Errorf("a publishable key sent %s", w.path)
		}
	}
}

func TestALaterConfigRestoresWhatAnEarlierOneTurnedDown(t *testing.T) {
	c, _ := scripted1(t, Options{EventSampleRate: Ptr(0.5)})
	m := c.o.Transport.(*mock)
	m.config = map[string]any{"enabled": false, "event_sample_rate": 0.1}
	c.loadConfig()
	if c.now() != nil {
		t.Fatal("enabled false left the client on")
	}
	m.config = map[string]any{"event_sample_rate": 0.9}
	c.loadConfig()
	if set := c.now(); set == nil || set.eventRate != 0.5 {
		t.Errorf("a config lifting the restriction left %+v, want enabled with the code's rate of 0.5", set)
	}
}

func TestAStoppedHeartbeatCanStartAgain(t *testing.T) {
	c, _ := scripted1(t, Options{Heartbeats: HeartbeatsOn})
	first := c.StartHeartbeat("worker")
	first.Stop()
	if again := c.StartHeartbeat("worker"); again == first {
		t.Error("StartHeartbeat after Stop returned the stopped heartbeat")
	}
}

type nilFailure struct{ why string }

func (e *nilFailure) Error() string { return e.why }

func TestATypedNilErrorIsReported(t *testing.T) {
	c, sent := scripted1(t, Options{})
	if c.CaptureException(c.EnterScope(context.Background()), (*nilFailure)(nil)) == "" {
		t.Fatal("a nil *nilFailure in an error was dropped")
	}
	c.Flush(0)
	ex := anyMap(anyList(errorsSent(sent)[0]["exceptions"])[0])
	if ex["type"] != "*tasalio.nilFailure" || ex["value"] != "<nil>" {
		t.Errorf("sent %v", ex)
	}
}

func TestADependencyIsNotInAppWhateverItsFilePath(t *testing.T) {
	saved := depModules
	depModules = []string{"github.com/acme/lib", "gopkg.in/yaml.v3"}
	t.Cleanup(func() { depModules = saved })
	c, _ := scripted1(t, Options{})
	for _, f := range []runtime.Frame{
		{Function: "github.com/acme/lib/store.Get", File: "github.com/acme/lib/store/get.go", Line: 3},
		{Function: "gopkg.in/yaml%2ev3.(*decoder).unmarshal", File: "gopkg.in/yaml.v3/decode.go", Line: 3},
	} {
		if fr := c.frame(f); fr["in_app"] != false || !strings.HasPrefix(f.File, fmt.Sprint(fr["module"])) {
			t.Errorf("%s: in_app %v, module %v", f.Function, fr["in_app"], fr["module"])
		}
	}
}

func TestInitAfterCloseBuildsANewClient(t *testing.T) {
	o := Options{Key: "tsl_sk_x", Host: "https://ingest.test", HandleSignals: Ptr(false), Transport: &mock{script: &[]scripted{}, sent: &[]wire{}, config: map[string]any{}}, Logger: slog.New(slog.DiscardHandler)}
	first := Init(o)
	first.Close(time.Millisecond)
	second := Init(o)
	t.Cleanup(func() { second.Close(time.Millisecond); defaultClient.Store(nil) })
	if second == first {
		t.Error("Init after Close returned the closed client")
	}
}

func TestAJobContinuesTheTraceAndIdentityItWasQueuedWith(t *testing.T) {
	c, sent := scripted1(t, Options{})
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	r.Header.Add("Baggage", "vendor=1")
	r.Header.Add("Baggage", "tasalio.device_id=d1")
	r.Header.Add("Cookie", "a=1")
	r.Header.Add("Cookie", "tsl_ses=s1.1.2")
	headers := c.Inject(c.ScopeFromRequest(r))
	job := c.ScopeFromHeaders(context.Background(), headers)
	c.CaptureException(job, errors.New("job failed"))
	c.Flush(0)
	e := errorsSent(sent)[0]
	if e["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || e["device_id"] != "d1" || e["session_id"] != "s1" {
		t.Errorf("the job's error carries trace %v device %v session %v; headers %v", e["trace_id"], e["device_id"], e["session_id"], headers)
	}
}

func TestTheLoggedCausesStayBounded(t *testing.T) {
	c, _ := scripted1(t, Options{})
	for i := range 3000 {
		c.warn(strconv.Itoa(i), "x")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.logged) > 1000 {
		t.Errorf("%d causes remembered", len(c.logged))
	}
}

func TestOutgoingHeadersTheAppSetUnderAnyCase(t *testing.T) {
	c, _ := scripted1(t, Options{TracePropagationTargets: []string{"https://api.test"}})
	var got http.Header
	rt := c.RoundTripper(roundTrip(func(r *http.Request) (*http.Response, error) {
		got = r.Header
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}))
	ctx := c.ScopeFromRequest(httptest.NewRequest("GET", "/", nil))
	req := httptest.NewRequest("GET", "https://api.test/x", nil).WithContext(ctx)
	req.Header["traceparent"] = []string{"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	rt.RoundTrip(req)
	//lint:ignore SA1008 an app may set a raw lowercase key, the case under test
	if n := len(got["traceparent"]) + len(got["Traceparent"]); n != 1 {
		t.Errorf("%d traceparent headers went out, want the app's one", n)
	}
	if c.propagates("https://api.test.evil.io/x", "api.test.evil.io") || !c.propagates("https://api.test:8443/x", "api.test") {
		t.Error("a URL target matched past its host, or missed its own host")
	}
}

func TestAFatalLineIsNamedFatal(t *testing.T) {
	c, sent := scripted1(t, Options{})
	c.Logger().Log(context.Background(), slog.LevelError+4, "ledger gone")
	c.Flush(0)
	for _, w := range *sent {
		if w.path == "/v1/logs" {
			if !strings.Contains(w.raw, `"severityNumber":21,"severityText":"fatal"`) {
				t.Errorf("sent %s", w.raw)
			}
			return
		}
	}
	t.Error("no log was sent")
}
