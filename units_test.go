package tasalio

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
			Name, Endpoint, Action, Degrade string
			Status                          int
			Body                            map[string]any
			Headers                         map[string]string
			Wait                            any
			Categories                      []string
			Billing                         bool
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
			d := decide(cats, c.Status, c.Body, h)
			if d.action != c.Action {
				t.Fatalf("action %s, want %s", d.action, c.Action)
			}
			switch w := c.Wait.(type) {
			case float64:
				if math.Abs(d.wait-w) > 1.5 {
					t.Errorf("wait %v, want %v", d.wait, w)
				}
			case string:
				if d.wait != 0 {
					t.Errorf("wait %v, want the local schedule", d.wait)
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
