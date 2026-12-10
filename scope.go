package tasalio

import (
	"context"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// scope is what one unit of work knows: who, where, and its trace.
type scope struct {
	mu                    sync.Mutex
	user, device, session string
	tags                  map[string]string
	extra                 map[string]any // error context
	props                 map[string]any // registered event properties
	crumbs                []map[string]any

	traceID, parentID, rootID string
	sampled                   bool
	req                       *http.Request
	route                     func() string
}

type scopeKey struct{ c *Client }
type spanKey struct{ c *Client }

// Breadcrumb is a step recorded for the next error.
type Breadcrumb struct {
	Category, Message, Level string
	Data                     map[string]any
}

// Call carries per-call options. UserID and DeviceID apply to that call only.
type Call struct {
	UserID, DeviceID string
	EventID          string            // Track and captures: the caller's own UUID, so a retried job sends the same record again
	Timestamp        time.Time         // Track and captures: when it happened; default now
	Unhandled        bool              // captures: the app did not handle it
	Level            string            // captures: fatal, error, warning or info
	Tags             map[string]string // captures
	Context          map[string]any    // captures
	Mechanism        string            // captures: how it was caught, such as framework; default manual
	Attributes       map[string]any    // StartSpan: the span's attributes
}

func one(call []Call) Call {
	if len(call) > 0 {
		return call[0]
	}
	return Call{}
}

func (c *Client) scope(ctx context.Context) *scope {
	if ctx != nil {
		if s, ok := ctx.Value(scopeKey{c}).(*scope); ok {
			return s
		}
	}
	return c.base
}

// unit is the scope of the unit of work in ctx, or nil with a debug line when ctx has none:
// a user, breadcrumb or reset set there would otherwise reach every other context without one.
func (c *Client) unit(ctx context.Context, call string) *scope {
	if s := c.scope(ctx); s != c.base {
		return s
	}
	c.debug(call + " was given a context without a scope and did nothing; pass the request's context, or start one with Middleware, EnterScope or WithScope")
	return nil
}

func (s *scope) copy(actor bool) *scope {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := &scope{tags: maps.Clone(s.tags), extra: maps.Clone(s.extra), props: maps.Clone(s.props)}
	if actor {
		n.user, n.device, n.session, n.crumbs = s.user, s.device, s.session, slices.Clone(s.crumbs)
		n.traceID, n.parentID, n.rootID, n.sampled, n.req, n.route = s.traceID, s.parentID, s.rootID, s.sampled, s.req, s.route
	}
	return n
}

func (s *scope) setTag(k, v string) {
	if k == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tags == nil {
		s.tags = map[string]string{}
	}
	s.tags[k] = v
}

func ctxOr(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// fresh starts a unit of work: the process-wide tags, context and properties, no actor, a new trace.
func (c *Client) fresh(traceID, parentID string, sampled *bool) *scope {
	s := c.base.copy(false)
	s.traceID, s.parentID, s.rootID = traceID, parentID, newID(8)
	if s.traceID == "" {
		s.traceID = newID(16)
	}
	set := c.now()
	switch {
	case set == nil || !set.traces || c.external.Load() != nil:
	case sampled != nil:
		s.sampled = *sampled
	default:
		s.sampled = fnv(s.traceID) < set.traceRate
	}
	return s
}

// EnterScope starts a fresh unit of work (a job, a task) with no actor and a new trace id.
func (c *Client) EnterScope(ctx context.Context) context.Context {
	ctx = ctxOr(ctx)
	if c.inert {
		return ctx
	}
	return context.WithValue(ctx, scopeKey{c}, c.fresh("", "", nil))
}

// ScopeFromRequest starts a fresh unit of work for an incoming request, continuing its
// traceparent and adopting the device and session from baggage or the tsl_did and tsl_ses cookies.
func (c *Client) ScopeFromRequest(r *http.Request) context.Context {
	if r == nil {
		c.warn("scopeFromRequest", "ScopeFromRequest was given no request")
		return context.Background()
	}
	ctx := ctxOr(r.Context())
	if c.inert {
		return ctx
	}
	defer c.guard("ScopeFromRequest")
	trace, parent, sampled := parseTraceparent(r.Header.Get("traceparent"))
	s := c.fresh(trace, parent, sampled)
	bag := parseBaggage(r.Header.Values("baggage"))
	device, session := bag["tasalio.device_id"], bag["tasalio.session_id"]
	if device == "" {
		device = cookie(r, "tsl_did")
	}
	if session == "" {
		session, _, _ = strings.Cut(cookie(r, "tsl_ses"), ".")
	}
	if device != "" {
		if s.device = validID(device); s.device == "" {
			c.warn("blocked-device", "ignored a device id that is not an id: "+clip(device, 40))
		}
	}
	if session != "" {
		s.session = validID(session)
	}
	s.req = r
	return context.WithValue(ctx, scopeKey{c}, s)
}

func cookie(r *http.Request, name string) string {
	ck, err := r.Cookie(name)
	if err != nil {
		return ""
	}
	if v, err := url.QueryUnescape(ck.Value); err == nil {
		return v
	}
	return ck.Value
}

func parseTraceparent(h string) (trace, parent string, sampled *bool) {
	parts := strings.Split(strings.TrimSpace(h), "-")
	if len(parts) < 4 || len(parts[0]) != 2 || parts[0] == "ff" || !isHex(parts[1], 32) || !isHex(parts[2], 16) || len(parts[3]) != 2 {
		return "", "", nil
	}
	flag := (hexVal(parts[3][1]) & 1) == 1
	return strings.ToLower(parts[1]), strings.ToLower(parts[2]), &flag
}

func isHex(s string, n int) bool {
	if len(s) != n || strings.Trim(s, "0") == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if hexVal(s[i]) < 0 {
			return false
		}
	}
	return true
}

func hexVal(b byte) int {
	switch {
	case b >= '0' && b <= '9':
		return int(b - '0')
	case b >= 'a' && b <= 'f':
		return int(b-'a') + 10
	case b >= 'A' && b <= 'F':
		return int(b-'A') + 10
	}
	return -1
}

func parseBaggage(values []string) map[string]string {
	out := map[string]string{}
	for _, v := range values {
		for _, member := range strings.Split(v, ",") {
			k, val, ok := strings.Cut(member, "=")
			if !ok {
				continue
			}
			val, _, _ = strings.Cut(val, ";")
			if un, err := url.PathUnescape(strings.TrimSpace(val)); err == nil {
				val = un
			}
			out[strings.TrimSpace(k)] = strings.TrimSpace(val)
		}
	}
	return out
}

// WithScope runs fn in a fork of the current scope and returns what fn returns.
func (c *Client) WithScope(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		c.warn("withScope", "WithScope was given no function")
		return nil
	}
	ctx = ctxOr(ctx)
	if !c.inert {
		ctx = context.WithValue(ctx, scopeKey{c}, c.scope(ctx).copy(true))
	}
	return fn(ctx)
}

// SetUser sets the user of the current scope. An empty id clears it; the device stays.
func (c *Client) SetUser(ctx context.Context, userID string) {
	if c.inert {
		return
	}
	defer c.guard("SetUser")
	id := validID(userID)
	if id == "" && strings.TrimSpace(userID) != "" {
		c.warn("invalid-user", "SetUser was given a value that is not a user id; the user is cleared")
	}
	if s := c.unit(ctx, "SetUser"); s != nil {
		s.mu.Lock()
		s.user = id
		s.mu.Unlock()
	}
}

// Reset clears the current scope and re-applies the configured Tags.
func (c *Client) Reset(ctx context.Context) {
	if c.inert {
		return
	}
	s := c.unit(ctx, "Reset")
	if s == nil {
		return
	}
	s.mu.Lock()
	s.user, s.device, s.session, s.crumbs, s.extra, s.props = "", "", "", nil, nil, nil
	s.tags = maps.Clone(c.o.Tags)
	s.mu.Unlock()
}

func (c *Client) SetTag(ctx context.Context, key, value string) {
	if c.inert {
		return
	}
	c.scope(ctx).setTag(key, value)
}

func (c *Client) SetTags(ctx context.Context, tags map[string]string) {
	for k, v := range tags {
		c.SetTag(ctx, k, v)
	}
}

// SetContext annotates errors of the current scope; it never reaches events.
func (c *Client) SetContext(ctx context.Context, name string, value any) {
	if c.inert || name == "" {
		return
	}
	defer c.guard("SetContext")
	v := c.scrub(true).field(name, value, 255, 2)
	s := c.scope(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.extra == nil {
		s.extra = map[string]any{}
	}
	s.extra[name] = v
}

// Register adds properties to every event of the current scope; they never reach errors.
func (c *Client) Register(ctx context.Context, props map[string]any) {
	if c.inert || len(props) == 0 {
		return
	}
	defer c.guard("Register")
	clean, _ := c.scrub(true).value(props, 255, 1).(map[string]any)
	s := c.scope(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.props == nil {
		s.props = map[string]any{}
	}
	maps.Copy(s.props, clean)
}

func (c *Client) Unregister(ctx context.Context, key string) {
	if c.inert {
		return
	}
	s := c.scope(ctx)
	s.mu.Lock()
	delete(s.props, key)
	s.mu.Unlock()
}

// AddBreadcrumb records a step for the next error of the current scope.
func (c *Client) AddBreadcrumb(ctx context.Context, b Breadcrumb) {
	if c.inert {
		return
	}
	defer c.guard("AddBreadcrumb")
	s := c.unit(ctx, "AddBreadcrumb")
	if s == nil {
		return
	}
	item := map[string]any{"timestamp": time.Now().UTC().Format(time.RFC3339Nano), "category": b.Category, "message": b.Message}
	if b.Level != "" {
		item["level"] = b.Level
	}
	if len(b.Data) > 0 {
		item["data"] = b.Data
	}
	if item = c.finish(item, c.o.BeforeBreadcrumb, "BeforeBreadcrumb", "", (*scrubber).crumb); item == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.crumbs = append(s.crumbs, item)
	if len(s.crumbs) > 50 {
		s.crumbs = s.crumbs[len(s.crumbs)-50:]
	}
}

// who is the identity of one call: the scope's, or the call's own when it names one.
func (c *Client) who(s *scope, call Call) (user, device, session string, ok bool) {
	s.mu.Lock()
	user, device, session = s.user, s.device, s.session
	s.mu.Unlock()
	if call.UserID != "" {
		if user = validID(call.UserID); user == "" {
			return "", "", "", false
		}
	}
	if call.DeviceID != "" {
		if device = validID(call.DeviceID); device == "" {
			return "", "", "", false
		}
	}
	return user, device, session, true
}
