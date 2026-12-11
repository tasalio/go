package tasalio

import (
	"context"
	"embed"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"fmt"
	fnv1a "hash/fnv"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tasalio/go/internal/selftest"
)

//go:embed spec/contracts/blocked-ids.json spec/contracts/inbound-filter.json spec/contracts/reserved-traits.json
//go:embed spec/contracts/redact-patterns.json spec/contracts/redacted-keys.json spec/contracts/bot-user-agents.json
var contracts embed.FS

var (
	blocked   = map[string]bool{"": true}
	denyText  []string
	canonical = map[string]bool{}
	aliases   = map[string]string{}
	bots      []string
)

func init() {
	var ids struct{ Blocked []string }
	var filter struct{ DenyMessageSubstrings []string }
	var traits struct {
		Canonical []string
		Aliases   map[string]string
	}
	var values struct {
		Mask     string
		MinBytes int
		Patterns []struct{ Name, Pattern, Flags, Replace, Check string }
	}
	var keys struct{ Keys []string }
	var agents struct{ Substrings []string }
	read := func(name string, v any) {
		b, _ := contracts.ReadFile("spec/contracts/" + name)
		_ = json.Unmarshal(b, v)
	}
	read("blocked-ids.json", &ids)
	read("inbound-filter.json", &filter)
	read("reserved-traits.json", &traits)
	read("redact-patterns.json", &values)
	read("redacted-keys.json", &keys)
	read("bot-user-agents.json", &agents)
	for _, id := range ids.Blocked {
		blocked[id] = true
	}
	denyText = filter.DenyMessageSubstrings
	for _, k := range traits.Canonical {
		canonical[k] = true
	}
	aliases = traits.Aliases
	mask, minRedact = pick(values.Mask, mask), pick(values.MinBytes, minRedact)
	for _, p := range values.Patterns {
		expr := p.Pattern
		if p.Flags != "" {
			expr = "(?" + p.Flags + ")" + expr
		}
		if re, err := regexp.Compile(expr); err == nil {
			valuePatterns = append(valuePatterns, valuePattern{name: p.Name, replace: p.Replace, check: p.Check, re: re})
		}
	}
	for _, k := range keys.Keys {
		builtinKeys = append(builtinKeys, words(k))
	}
	for _, a := range agents.Substrings {
		bots = append(bots, strings.ToLower(a))
	}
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
	var b [16]byte
	for i := range b {
		b[i] = byte(rand.Uint32())
	}
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	var out [36]byte
	hex.Encode(out[:], b[:4])
	hex.Encode(out[9:], b[4:6])
	hex.Encode(out[14:], b[6:8])
	hex.Encode(out[19:], b[8:10])
	hex.Encode(out[24:], b[10:])
	out[8], out[13], out[18], out[23] = '-', '-', '-', '-'
	return string(out[:])
}

// stamp is at, or now, as the wire wants it.
func stamp(at time.Time) string {
	if at.IsZero() {
		at = time.Now()
	}
	return at.UTC().Format("2006-01-02T15:04:05.000Z")
}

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

// scrubber makes the bounded, plain copy of a record that is queued. It reads data and runs none of
// the app's code: no String, Error or MarshalJSON of a type that is not the standard library's (spec section 19.7).
type scrubber struct {
	c      *Client
	redact bool // filter keys and values and cut to the limits; without it, cut a kilobyte later, for a hook to see
	fresh  bool // no hook touched the record, so its source lines are still as source() filtered them
	budget int
	strict bool // in a field a hook added, where a value with no JSON form costs the record
	bad    bool
}

func (c *Client) scrub(redact bool) *scrubber { return &scrubber{c: c, redact: redact, budget: 1000} }

// plain is a string no pattern runs on: a name, an id, a type.
func plain(v any, limit int) any {
	if s, ok := v.(string); ok && (len(s) > limit || !utf8.ValidString(s)) {
		return clip(s, limit)
	}
	return v
}

func (s *scrubber) str(x string, limit int) string {
	if !s.redact {
		return clip(x, limit+1024)
	}
	return s.c.text(x, limit)
}

func (s *scrubber) text(v any, limit int) any {
	if x, ok := v.(string); ok {
		return s.str(x, limit)
	}
	return s.value(v, limit, 4)
}

func (s *scrubber) field(key string, v any, limit, depth int) any {
	if s.redact && s.c.redacted(key) {
		return mask
	}
	return s.value(v, limit, depth)
}

// value is v as plain JSON data: strings of at most limit bytes, containers at most three deep, 1000 values in all.
func (s *scrubber) value(v any, limit, depth int) (out any) {
	defer func() {
		if recover() != nil {
			out = "[unreadable]"
		}
	}()
	if s.budget--; s.budget < 0 {
		return nil
	}
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return s.str(x, limit)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			s.bad = s.bad || s.strict
			return nil
		}
		return x
	case float32:
		return s.value(float64(x), limit, depth)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case time.Duration:
		return x.String()
	case []byte:
		return s.str(string(x[:min(len(x), limit+2048)]), limit)
	case map[string]any:
		if depth > 3 {
			return "[Truncated]"
		}
		m := make(map[string]any, len(x))
		for k, e := range x {
			if s.budget <= 0 {
				break
			}
			m[clip(k, 128)] = s.field(k, e, limit, depth+1)
		}
		return m
	case []any:
		if depth > 3 {
			return "[Truncated]"
		}
		list := make([]any, 0, min(len(x), 100))
		for i := 0; i < len(x) && i < 100 && s.budget > 0; i++ {
			list = append(list, s.value(x[i], limit, depth+1))
		}
		return list
	case *http.Request:
		if x == nil {
			return nil
		}
		m := map[string]any{"method": x.Method}
		if x.URL != nil {
			m["url"] = reducePath(x.URL.Path)
		}
		return m
	case *url.URL:
		if x == nil {
			return nil
		}
		return s.str(x.String(), limit)
	}
	rv := reflect.ValueOf(v)
	kind := rv.Kind()
	if (kind == reflect.Pointer || kind == reflect.Map || kind == reflect.Slice || kind == reflect.Func || kind == reflect.Chan) && rv.IsNil() {
		return nil
	}
	if e, ok := v.(error); ok {
		if msg, ok := errorText(e); ok {
			return s.str(msg, limit)
		}
		return rv.Type().String()
	}
	switch kind {
	case reflect.String:
		return s.str(rv.String(), limit)
	case reflect.Bool:
		return rv.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint()
	case reflect.Float32, reflect.Float64:
		return s.value(rv.Float(), limit, depth)
	}
	switch v.(type) {
	case fmt.Stringer, json.Marshaler, encoding.TextMarshaler:
		return rv.Type().String()
	}
	switch kind {
	case reflect.Pointer:
		return s.value(rv.Elem().Interface(), limit, depth)
	case reflect.Map, reflect.Slice, reflect.Array, reflect.Struct:
		if depth > 3 {
			return "[Truncated]"
		}
	default:
		s.bad = s.bad || s.strict
		return nil
	}
	switch kind {
	case reflect.Map:
		m := map[string]any{}
		for it := rv.MapRange(); it.Next() && s.budget > 0; {
			if k, ok := keyText(it.Key()); ok {
				m[clip(k, 128)] = s.field(k, it.Value().Interface(), limit, depth+1)
			}
		}
		return m
	case reflect.Struct:
		m := map[string]any{}
		for i, t := 0, rv.Type(); i < t.NumField() && s.budget > 0; i++ {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if !f.IsExported() || name == "-" {
				continue
			}
			name = pick(name, f.Name)
			m[clip(name, 128)] = s.field(name, rv.Field(i).Interface(), limit, depth+1)
		}
		return m
	}
	list := []any{}
	for i := 0; i < rv.Len() && i < 100 && s.budget > 0; i++ {
		list = append(list, s.value(rv.Index(i).Interface(), limit, depth+1))
	}
	return list
}

// keyText is a map key as text, read by its kind.
func keyText(k reflect.Value) (string, bool) {
	switch k.Kind() {
	case reflect.String:
		return k.String(), true
	case reflect.Bool:
		return strconv.FormatBool(k.Bool()), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(k.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(k.Uint(), 10), true
	}
	return "", false
}

// errorText is an error's message when reading it runs only the standard library: the error and
// all it wraps are types of the standard library, as errors.New and fmt.Errorf make them.
func errorText(err error) (msg string, ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	if !standardError(err, 0) {
		return "", false
	}
	return err.Error(), true
}

func standardError(err error, depth int) bool {
	if err == nil {
		return true
	}
	t := reflect.TypeOf(err)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	// ponytail: a standard package is one whose first path element has no dot, as the go command reads it;
	// an app in a module named without a dot gets its errors read too. Compare with the build's module list if that matters.
	p := t.PkgPath()
	first, _, _ := strings.Cut(p, "/")
	if depth > 16 || p == "" || p == "main" || strings.Contains(first, ".") || mainModule != "" && (p == mainModule || strings.HasPrefix(p, mainModule+"/")) {
		return false
	}
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			if !standardError(e, depth+1) {
				return false
			}
		}
	case interface{ Unwrap() error }:
		return standardError(u.Unwrap(), depth+1)
	}
	return true
}

// extra is a field the SDK did not put on the record: a hook did.
func (s *scrubber) extra(v any) any {
	s.strict = true
	defer func() { s.strict = false }()
	return s.value(v, 255, 1)
}

// event is a /v1/batch item.
func (s *scrubber) event(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "name", "event_id", "timestamp", "user_id", "device_id", "session_id", "trace_id", "span_id":
			out[k] = plain(v, 255)
		case "payload":
			payload, _ := s.value(v, 255, 1).(map[string]any)
			if len(payload) > 255 {
				for _, k := range slices.Sorted(maps.Keys(payload))[255:] {
					delete(payload, k)
				}
				s.c.warn("too-many-properties", "an event had more than 255 properties; the rest were left out")
			}
			out[k] = payload
		default:
			out[k] = s.extra(v)
		}
	}
	return out
}

// crumb is one breadcrumb.
func (s *scrubber) crumb(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "timestamp", "category", "level":
			out[k] = plain(v, 128)
		case "message":
			out[k] = s.text(v, 1024)
		case "data":
			out[k] = s.value(v, 255, 1)
		default:
			out[k] = s.extra(v)
		}
	}
	return out
}

// finish takes a record through its hook, then redacts and cuts it (spec section 14). nil means it was dropped.
func (c *Client) finish(item map[string]any, hook func(map[string]any) map[string]any, name, cat string, shape func(*scrubber, map[string]any) map[string]any) map[string]any {
	s := c.scrub(true)
	s.fresh = hook == nil
	if hook != nil {
		if item = c.hook(hook, shape(c.scrub(false), item), name); item == nil {
			c.q.count("before_send", cat, 1)
			return nil
		}
	}
	if item = shape(s, item); s.bad {
		c.warn("unserialisable:"+cat, fmt.Sprintf("dropped a record that %s made impossible to send as JSON", name))
		c.q.count("invalid", cat, 1)
		return nil
	}
	return item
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
	cl := one(call)
	s := c.scope(ctx)
	user, device, session, ok := c.who(s, cl)
	if !ok {
		c.warn("invalid-call-id", "refused an event whose user or device id is not an id")
		c.q.count("invalid", "event", 1)
		return
	}
	s.mu.Lock()
	payload := make(map[string]any, len(s.props)+len(props)+1)
	maps.Copy(payload, s.props)
	route := s.route
	s.mu.Unlock()
	maps.Copy(payload, props)
	if rt := route.get(); rt != "" {
		payload["$route"] = rt
	}
	item := map[string]any{"name": name, "event_id": c.eventID(cl), "timestamp": stamp(cl.Timestamp), "payload": payload}
	put(item, "user_id", user)
	put(item, "device_id", device)
	put(item, "session_id", session)
	trace, span, _ := c.traceOf(ctx)
	put(item, "trace_id", trace)
	put(item, "span_id", span)
	if item = c.finish(item, c.o.BeforeTrack, "BeforeTrack", "event", (*scrubber).event); item == nil {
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

// eventID is the caller's own id for a record, or a new one.
func (c *Client) eventID(call Call) string {
	id := strings.ToLower(strings.TrimSpace(call.EventID))
	if id == "" {
		return uuid()
	}
	if !isUUID(id) {
		c.warn("event-id", "an EventID that is not a UUID was replaced by a new one")
		return uuid()
	}
	return id
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		if dash := i == 8 || i == 13 || i == 18 || i == 23; dash != (s[i] == '-') || !dash && hexVal(s[i]) < 0 {
			return false
		}
	}
	return true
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
		for k, v := range m {
			if c.redacted(k) {
				m[k] = mask
			} else if text, ok := v.(string); ok {
				m[k] = c.text(text, 255)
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
