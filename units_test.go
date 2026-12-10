package tasalio

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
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
		}
	}
	fixture(t, "privacy.json", &f)
	for _, tc := range f.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if !capabilities[tc.Capability] {
				t.Skip("capability " + tc.Capability)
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
				sent := c.scrub(true).request(c.request(r, "")).(map[string]any)
				got, out = lower(sent["headers"].(map[string]any)), lower(out.(map[string]any))
			case "path":
				got = (&Client{}).request(&http.Request{URL: &url.URL{Path: in.(string)}}, "")["url"]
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
