package tasalio

import (
	"context"
	"embed"
	"encoding"
	"encoding/json"
	"fmt"
	fnv1a "hash/fnv"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tasalio/go/internal/selftest"
)

//go:embed spec/contracts/blocked-ids.json spec/contracts/inbound-filter.json spec/contracts/reserved-traits.json
var contracts embed.FS

var (
	blocked   = map[string]bool{"": true}
	denyText  []string
	canonical = map[string]bool{}
	aliases   = map[string]string{}
)

func init() {
	var ids struct{ Blocked []string }
	var filter struct{ DenyMessageSubstrings []string }
	var traits struct {
		Canonical []string
		Aliases   map[string]string
	}
	read := func(name string, v any) {
		b, _ := contracts.ReadFile("spec/contracts/" + name)
		_ = json.Unmarshal(b, v)
	}
	read("blocked-ids.json", &ids)
	read("inbound-filter.json", &filter)
	read("reserved-traits.json", &traits)
	for _, id := range ids.Blocked {
		blocked[id] = true
	}
	denyText = filter.DenyMessageSubstrings
	for _, k := range traits.Canonical {
		canonical[k] = true
	}
	aliases = traits.Aliases
}

// validID is the trimmed id, or "" when it is not an id at all.
func validID(s string) string {
	t := strings.TrimSpace(s)
	if len(t) > 255 || blocked[strings.ToLower(t)] {
		return ""
	}
	return t
}

func fnv(s string) float64 {
	h := fnv1a.New32a()
	h.Write([]byte(s))
	return float64(h.Sum32()) / float64(math.MaxUint32)
}

func newID(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rand.Uint32())
	}
	return fmt.Sprintf("%x", b)
}

func uuid() string {
	b := make([]byte, 16)
	for i := range b {
		b[i] = byte(rand.Uint32())
	}
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func stamp() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

// clip cuts s to at most n bytes of valid UTF-8.
func clip(s string, n int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "�")
	}
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// redacted is true when an entry's words appear as a run in the key's words.
func (c *Client) redacted(key string) bool {
	w := words(key)
	for _, r := range c.redact {
		for i := 0; i+len(r) <= len(w); i++ {
			if slices.Equal(w[i:i+len(r)], r) {
				return true
			}
		}
	}
	return false
}

// cleanMap is a bounded, scrubbed, JSON-safe copy of caller data.
func (c *Client) cleanMap(m map[string]any) map[string]any {
	out, _ := c.clean(m, 1).(map[string]any)
	if out == nil {
		out = map[string]any{}
	}
	return out
}

// clean copies v into plain JSON values: strings at most 255 bytes, containers at most
// three deep, at most 1000 values, keys matching the redaction list filtered.
func (c *Client) clean(v any, depth int) any {
	budget := 1000
	return c.walk(v, depth, &budget)
}

func (c *Client) walk(v any, depth int, budget *int) (out any) {
	defer func() {
		if recover() != nil {
			out = "[unreadable]"
		}
	}()
	if *budget--; *budget < 0 {
		return nil
	}
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return clip(x, 255)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	case float32:
		return c.walk(float64(x), depth, budget)
	case error:
		return clip(x.Error(), 255)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return clip(string(x), 255)
	case json.Marshaler, encoding.TextMarshaler:
		b, err := json.Marshal(x)
		if err != nil {
			return nil
		}
		var y any
		if json.Unmarshal(b, &y) != nil {
			return nil
		}
		return c.walk(y, depth, budget)
	case fmt.Stringer:
		return clip(x.String(), 255)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return c.walk(rv.Elem().Interface(), depth, budget)
	case reflect.String:
		return clip(rv.String(), 255)
	case reflect.Bool:
		return rv.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint()
	case reflect.Float32, reflect.Float64:
		return c.walk(rv.Float(), depth, budget)
	case reflect.Map, reflect.Slice, reflect.Array, reflect.Struct:
		if depth > 3 {
			return "[Truncated]"
		}
	default:
		return nil
	}
	switch rv.Kind() {
	case reflect.Map:
		m := map[string]any{}
		for it := rv.MapRange(); it.Next() && *budget > 0; {
			k := fmt.Sprint(it.Key().Interface())
			if c.redacted(k) {
				m[clip(k, 128)] = "[Filtered]"
			} else {
				m[clip(k, 128)] = c.walk(it.Value().Interface(), depth+1, budget)
			}
		}
		return m
	case reflect.Slice, reflect.Array:
		list := []any{}
		for i := 0; i < rv.Len() && i < 100 && *budget > 0; i++ {
			list = append(list, c.walk(rv.Index(i).Interface(), depth+1, budget))
		}
		return list
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var y any
	if json.Unmarshal(b, &y) != nil {
		return nil
	}
	return c.walk(y, depth, budget)
}

// hook runs a before* hook once. A panic or nil drops the record, and so does a record the
// hook itself made by calling the SDK, which would otherwise recurse until the stack runs out.
func (c *Client) hook(fn func(map[string]any) map[string]any, item map[string]any, name string) (out map[string]any) {
	if fn == nil {
		return item
	}
	if inHook() {
		c.warn("hook-reentry:"+name, name+" called the SDK; what it sent from inside the hook was dropped")
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			c.warn("hook:"+name, fmt.Sprintf("%s panicked (%v); the record was dropped", name, p))
			out = nil
		}
	}()
	return fn(item)
}

func inHook() bool {
	pcs := make([]uintptr, 32)
	for _, pc := range pcs[:runtime.Callers(3, pcs)] {
		if fn := runtime.FuncForPC(pc - 1); fn != nil && fn.Name() == "github.com/tasalio/go.(*Client).hook" {
			return true
		}
	}
	return false
}

// Track sends an event. Names starting with $ are reserved for the SDKs.
func (c *Client) Track(ctx context.Context, name string, props map[string]any, call ...Call) {
	set := c.now()
	if set == nil {
		return
	}
	defer c.guard("Track")
	if !set.events {
		c.debug("events are off; an event was not sent")
		return
	}
	if name == "" || name[0] == '$' {
		c.warn("event-name:"+name, fmt.Sprintf("refused event %q: names must be non-empty and not start with $", clip(name, 64)))
		c.q.count("invalid", "event", 1)
		return
	}
	s := c.scope(ctx)
	user, device, session, ok := c.who(s, one(call))
	if !ok {
		c.warn("invalid-call-id", "refused an event whose user or device id is not an id")
		c.q.count("invalid", "event", 1)
		return
	}
	s.mu.Lock()
	payload := maps.Clone(s.props)
	route := s.route
	s.mu.Unlock()
	if payload == nil {
		payload = map[string]any{}
	}
	maps.Copy(payload, c.cleanMap(props))
	if route != nil && route() != "" {
		payload["$route"] = route()
	}
	if len(payload) > 255 {
		keys := slices.Sorted(maps.Keys(payload))
		for _, k := range keys[255:] {
			delete(payload, k)
		}
		c.warn("too-many-properties", "an event had more than 255 properties; the rest were left out")
	}
	item := map[string]any{"name": clip(name, 255), "event_id": uuid(), "timestamp": stamp(), "payload": payload}
	put(item, "user_id", user)
	put(item, "device_id", device)
	put(item, "session_id", session)
	if item = c.hook(c.o.BeforeTrack, item, "BeforeTrack"); item == nil {
		c.q.count("before_send", "event", 1)
		return
	}
	unit := user
	if unit == "" {
		unit = device
	}
	if set.eventRate < 1 && !selftest.Is(ctx) && (unit == "" && rand.Float64() >= set.eventRate || unit != "" && fnv(unit) >= set.eventRate) {
		c.q.count("sample_rate", "event", 1)
		return
	}
	c.q.add("event", item)
}

func put(m map[string]any, k, v string) {
	if v != "" {
		m[k] = v
	}
}

// Identify links the current device to userID, sets traits, and makes userID the scope's user.
func (c *Client) Identify(ctx context.Context, userID string, set, setOnce map[string]any, call ...Call) {
	if c.now() == nil {
		return
	}
	defer c.guard("Identify")
	id := validID(userID)
	if id == "" {
		c.warn("invalid-identify", "Identify was given a value that is not a user id")
		c.q.count("invalid", "identify", 1)
		return
	}
	cl := one(call)
	s := c.scope(ctx)
	_, device, _, ok := c.who(s, Call{DeviceID: cl.DeviceID})
	if !ok {
		c.warn("invalid-call-id", "Identify was given a device id that is not an id")
		c.q.count("invalid", "identify", 1)
		return
	}
	if s != c.base {
		s.mu.Lock()
		s.user = id
		s.mu.Unlock()
	}
	c.identify(id, device, set, setOnce, nil)
}

// SetTraits sets traits of the current scope's user.
func (c *Client) SetTraits(ctx context.Context, set, setOnce map[string]any) {
	c.traitsOf(ctx, set, setOnce, nil)
}

// UnsetTraits removes traits of the current scope's user.
func (c *Client) UnsetTraits(ctx context.Context, keys ...string) {
	unset := make([]any, len(keys))
	for i, k := range keys {
		unset[i] = k
	}
	c.traitsOf(ctx, nil, nil, unset)
}

func (c *Client) traitsOf(ctx context.Context, set, setOnce map[string]any, unset []any) {
	if c.now() == nil {
		return
	}
	defer c.guard("SetTraits")
	s := c.scope(ctx)
	s.mu.Lock()
	user := s.user
	s.mu.Unlock()
	if user == "" {
		c.warn("traits-no-user", "traits need a user: call Identify or SetUser first")
		return
	}
	c.identify(user, "", set, setOnce, unset)
}

func (c *Client) identify(user, device string, set, setOnce map[string]any, unset []any) {
	s, once, un, drops := parseTraits(set, setOnce, unset)
	for _, d := range drops {
		c.warn("trait:"+d.Key+d.Code, fmt.Sprintf("trait %q dropped: %s", d.Key, d.Code))
	}
	for _, m := range []map[string]any{s, once} {
		for k := range m {
			if c.redacted(k) {
				m[k] = "[Filtered]"
			}
		}
	}
	entry := map[string]any{"user_id": user}
	put(entry, "device_id", device)
	if len(s) > 0 {
		entry["$set"] = s
	}
	if len(once) > 0 {
		entry["$set_once"] = once
	}
	if len(un) > 0 {
		entry["$unset"] = un
	}
	c.q.add("identify", entry)
}

type traitDrop struct{ Key, Code string }

func parseTraits(set, setOnce map[string]any, unset []any) (map[string]any, map[string]any, []string, []traitDrop) {
	var drops []traitDrop
	parse := func(in map[string]any) map[string]any {
		out := map[string]any{}
		for k, v := range in {
			key := k
			if strings.HasPrefix(k, "$") {
				if !canonical[k] {
					drops = append(drops, traitDrop{k, "reserved_key"})
					continue
				}
			} else if a, ok := aliases[strings.ToLower(k)]; ok {
				key = a
			}
			if len(key) > 128 {
				drops = append(drops, traitDrop{k, "key_too_large"})
				continue
			}
			switch x := v.(type) {
			case string:
				if len(x) > 255 {
					drops = append(drops, traitDrop{k, "value_too_large"})
					continue
				}
				out[key] = x
			case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
				out[key] = x
			case float64, float32:
				f := reflect.ValueOf(x).Float()
				if math.IsNaN(f) || math.IsInf(f, 0) {
					drops = append(drops, traitDrop{k, "invalid_type"})
					continue
				}
				out[key] = x
			default:
				drops = append(drops, traitDrop{k, "invalid_type"})
			}
		}
		return out
	}
	s, once := parse(set), parse(setOnce)
	for k := range once {
		if _, ok := s[k]; ok {
			delete(once, k)
			drops = append(drops, traitDrop{k, "conflicting_op"})
		}
	}
	var un []string
	for _, v := range unset {
		k, ok := v.(string)
		if !ok || k == "" {
			drops = append(drops, traitDrop{"", "invalid_type"})
			continue
		}
		if a, ok := aliases[strings.ToLower(k)]; ok {
			k = a
		}
		_, inSet := s[k]
		_, inOnce := once[k]
		if inSet || inOnce {
			drops = append(drops, traitDrop{k, "conflicting_op"})
			continue
		}
		un = append(un, k)
	}
	return s, once, un, drops
}
