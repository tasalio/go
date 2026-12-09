package tasalio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tasalio/go/internal/selftest"
)

// CaptureException sends err with the stack of this call, and each error it wraps
// (errors.Unwrap, errors.Join) as the cause chain. It returns the event id, or "" when dropped.
func (c *Client) CaptureException(ctx context.Context, err error, call ...Call) string {
	if err == nil {
		c.warn("nil-error", "CaptureException was given a nil error")
		return ""
	}
	set := c.now()
	if set == nil {
		return ""
	}
	defer c.guard("CaptureException")
	cl := one(call)
	return c.report(ctx, set, c.exceptions(err, callers()), pick(cl.Mechanism, "manual"), false, cl)
}

// CaptureMessage sends a message as an error. Level defaults to info.
func (c *Client) CaptureMessage(ctx context.Context, msg string, call ...Call) string {
	set := c.now()
	if set == nil {
		return ""
	}
	defer c.guard("CaptureMessage")
	cl := one(call)
	if cl.Level == "" {
		cl.Level = "info"
	}
	ex := map[string]any{"type": "Message", "value": clip(msg, 8192)}
	if fr := c.frames(callers()); len(fr) > 0 {
		ex["stack"] = fr
	}
	return c.report(ctx, set, []map[string]any{ex}, pick(cl.Mechanism, "manual"), true, cl)
}

func (c *Client) capturePanic(ctx context.Context, p any) {
	set := c.now()
	if set == nil || p == http.ErrAbortHandler {
		return
	}
	site := panicSite(callers())
	var exs []map[string]any
	if err, ok := p.(error); ok {
		if disconnected(err) {
			c.debug("a panic from a client that went away was not reported: " + err.Error())
			return
		}
		exs = c.exceptions(err, site)
	} else {
		ex := map[string]any{"type": "panic", "value": clip(fmt.Sprint(p), 8192)}
		if fr := c.frames(site); len(fr) > 0 {
			ex["stack"] = fr
		}
		exs = []map[string]any{ex}
	}
	c.report(ctx, set, exs, "panic", false, Call{Unhandled: true})
}

// disconnected is a write to a client that closed the connection: noise, not a crash.
func disconnected(err error) bool {
	if errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "broken pipe") || strings.Contains(msg, "connection reset by peer")
}

func callers() []uintptr {
	pcs := make([]uintptr, 64)
	return pcs[:runtime.Callers(2, pcs)]
}

// panicSite drops the frames above the innermost runtime.gopanic, the recover wrappers,
// so the stack ends where the panic happened.
func panicSite(pcs []uintptr) []uintptr {
	for i, pc := range pcs {
		if fn := runtime.FuncForPC(pc - 1); fn != nil && fn.Name() == "runtime.gopanic" {
			return pcs[i+1:]
		}
	}
	return pcs
}

// chain is err and what it wraps, thrown first, at most five.
func chain(err error) []error {
	var out []error
	var walk func(error)
	walk = func(e error) {
		if e == nil || len(out) >= 5 {
			return
		}
		out = append(out, e)
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		case interface{ Cause() error }:
			walk(u.Cause())
		}
	}
	walk(err)
	return out
}

func (c *Client) exceptions(err error, site []uintptr) []map[string]any {
	var out []map[string]any
	for i, e := range chain(err) {
		ex := map[string]any{"type": clip(reflect.TypeOf(e).String(), 256), "value": clip(message(e), 8192)}
		pcs := stackOf(e)
		if pcs == nil && i == 0 {
			pcs = site
		}
		if fr := c.frames(pcs); len(fr) > 0 {
			ex["stack"] = fr
		}
		out = append(out, ex)
	}
	return out
}

// message is the error's text without the query and credentials of a URL a *url.Error names.
func message(e error) string {
	msg := e.Error()
	var ue *url.Error
	if errors.As(e, &ue) {
		if u, err := url.Parse(ue.URL); err == nil && (u.RawQuery != "" || u.User != nil || u.Fragment != "") {
			u.RawQuery, u.User, u.Fragment = "", nil, ""
			msg = strings.ReplaceAll(msg, ue.URL, u.String())
		}
	}
	return msg
}

// stackOf reads a stack an error carries itself, the way the common error packages expose it:
// Callers() []uintptr, StackTrace() (pkg/errors), StackFrames() (go-errors), GetStackTracer() (pingcap).
func stackOf(e error) []uintptr {
	if s, ok := e.(interface{ Callers() []uintptr }); ok {
		return s.Callers()
	}
	v := reflect.ValueOf(e)
	if m := v.MethodByName("GetStackTracer"); m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() == 1 {
		if r := m.Call(nil)[0]; r.Kind() != reflect.Interface || !r.IsNil() {
			v = r
		}
	}
	for _, name := range []string{"StackTrace", "StackFrames"} {
		m := v.MethodByName(name)
		if !m.IsValid() || m.Type().NumIn() != 0 || m.Type().NumOut() != 1 || m.Type().Out(0).Kind() != reflect.Slice {
			continue
		}
		list := m.Call(nil)[0]
		var pcs []uintptr
		for i := 0; i < list.Len(); i++ {
			f := reflect.Indirect(list.Index(i))
			if f.Kind() == reflect.Struct {
				if f = f.FieldByName("ProgramCounter"); !f.IsValid() {
					continue
				}
			}
			if f.Kind() == reflect.Uintptr {
				pcs = append(pcs, uintptr(f.Uint()))
			}
		}
		return pcs
	}
	return nil
}

var mainModule = func() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		return info.Main.Path
	}
	return ""
}()

func ours(fn string) bool {
	for _, p := range []string{"runtime.", "log/slog.", "github.com/tasalio/go.", "github.com/tasalio/go/", "go.uber.org/zap", "github.com/rs/zerolog"} {
		if strings.HasPrefix(fn, p) {
			return true
		}
	}
	return false
}

// frames are crash last, at most 50, without the runtime's and the SDK's own.
func (c *Client) frames(pcs []uintptr) []map[string]any {
	if len(pcs) == 0 {
		return nil
	}
	var out []map[string]any
	it := runtime.CallersFrames(pcs)
	for {
		f, more := it.Next()
		if f.Function != "" && !ours(f.Function) {
			out = append(out, c.frame(f))
		}
		if !more {
			break
		}
	}
	slices.Reverse(out)
	if len(out) > 50 {
		out = out[len(out)-50:]
	}
	return out
}

func (c *Client) frame(f runtime.Frame) map[string]any {
	module, function := f.Function, f.Function
	slash := strings.LastIndex(module, "/") + 1
	if dot := strings.Index(module[slash:], "."); dot >= 0 {
		module, function = f.Function[:slash+dot], f.Function[slash+dot+1:]
	}
	first, _, _ := strings.Cut(module, "/")
	inApp := mainModule != "" && (module == mainModule || strings.HasPrefix(module, mainModule+"/")) || module == "main" ||
		strings.Contains(first, ".") && !strings.Contains(f.File, "/pkg/mod/") && !strings.Contains(f.File, "/vendor/") && !strings.Contains(f.File, "@v")
	out := map[string]any{"file": clip(f.File, 512), "line": f.Line, "function": clip(function, 512), "module": clip(module, 512), "in_app": inApp}
	if inApp {
		if lines := source(f.File); f.Line > 0 && f.Line <= len(lines) {
			i := f.Line - 1
			out["pre_context"] = lines[max(0, i-5):i]
			out["context_line"] = lines[i]
			out["post_context"] = lines[i+1 : min(len(lines), i+6)]
		}
	}
	return out
}

var sources sync.Map

// source is a file's lines, read once; nil when it cannot be read or is large.
func source(file string) []string {
	if v, ok := sources.Load(file); ok {
		return v.([]string)
	}
	var lines []string
	if st, err := os.Stat(file); err == nil && st.Size() < 1<<20 {
		if b, err := os.ReadFile(file); err == nil {
			for _, l := range bytes.Split(b, []byte("\n")) {
				lines = append(lines, clip(strings.TrimRight(string(l), "\r"), 512))
			}
		}
	}
	sources.Store(file, lines)
	return lines
}

func (c *Client) ignored(typ, msg string) bool {
	for _, s := range denyText {
		if strings.Contains(msg, s) {
			return true
		}
	}
	for _, s := range c.ignoreText {
		if strings.Contains(msg, s) || strings.Contains(typ, s) {
			return true
		}
	}
	for _, re := range c.ignore {
		if re.MatchString(msg) || re.MatchString(typ) {
			return true
		}
	}
	return false
}

func (c *Client) report(ctx context.Context, set *settings, exs []map[string]any, mech string, synthetic bool, call Call) string {
	if !set.errors {
		c.debug("errors are off; an error was not sent")
		return ""
	}
	if len(exs) == 0 {
		return ""
	}
	typ, _ := exs[0]["type"].(string)
	msg, _ := exs[0]["value"].(string)
	if c.ignored(typ, msg) {
		c.debug("dropped an error as known noise: " + clip(msg, 80))
		c.q.count("event_processor", "error", 1)
		return ""
	}
	s := c.scope(ctx)
	user, device, session, ok := c.who(s, call)
	if !ok {
		c.warn("invalid-call-id", "an error named a user or device that is not an id; it is sent without identity")
	}
	if c.repeat(typ, msg, exs, user, device) {
		c.q.count("deduplicated", "error", 1)
		return ""
	}
	level := call.Level
	if level == "" {
		level = "error"
	}
	id := uuid()
	item := map[string]any{"event_id": id, "timestamp": stamp(), "level": level, "release": c.release, "environment": c.environment,
		"exceptions": exs, "mechanism": map[string]any{"type": mech, "handled": !call.Unhandled, "synthetic": synthetic}}
	put(item, "user_id", user)
	put(item, "device_id", device)
	put(item, "session_id", session)
	trace, span, _ := c.traceOf(ctx)
	put(item, "trace_id", trace)
	put(item, "span_id", span)

	s.mu.Lock()
	tags := map[string]any{}
	for k, v := range s.tags {
		tags[k] = v
	}
	extra := map[string]any{}
	for k, v := range s.extra {
		extra[k] = v
	}
	crumbs := slices.Clone(s.crumbs)
	req, route := s.req, s.route
	s.mu.Unlock()
	for k, v := range call.Tags {
		tags[k] = v
	}
	for k, v := range c.cleanMap(call.Context) {
		extra[k] = v
	}
	if route != nil && route() != "" {
		extra["$route"] = route()
	}
	if len(tags) > 0 {
		item["tags"] = c.tags(tags)
	}
	if len(extra) > 0 {
		item["context"] = extra
	}
	if len(crumbs) > 0 {
		item["breadcrumbs"] = crumbs
	}
	if req != nil {
		item["request"] = c.request(req)
	}
	if item = c.hook(c.o.BeforeSend, item, "BeforeSend"); item == nil {
		c.q.count("before_send", "error", 1)
		return ""
	}
	if set.errorRate < 1 && !selftest.Is(ctx) && rand.Float64() >= set.errorRate {
		c.q.count("sample_rate", "error", 1)
		return ""
	}
	if !c.q.add("error", item) {
		return ""
	}
	return id
}

func (c *Client) tags(in map[string]any) map[string]any {
	out := map[string]any{}
	for _, k := range slices.Sorted(func(yield func(string) bool) {
		for k := range in {
			if !yield(k) {
				return
			}
		}
	}) {
		if len(out) == 32 {
			break
		}
		out[clip(k, 32)] = clip(fmt.Sprint(in[k]), 200)
	}
	return out
}

func (c *Client) request(r *http.Request) map[string]any {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	headers := map[string]any{}
	for k, v := range r.Header {
		if len(headers) < 50 && !c.redacted(k) && (c.o.SendDefaultPii || !personal(k)) {
			headers[clip(k, 128)] = clip(strings.Join(v, ", "), 1024)
		}
	}
	path := ""
	if r.URL != nil {
		path = r.URL.Path
	}
	return map[string]any{"method": r.Method, "url": clip(scheme+"://"+r.Host+path, 1024), "headers": headers}
}

// personal is a header that names the visitor's address, left out unless SendDefaultPii.
func personal(header string) bool {
	h := strings.ToLower(header)
	for _, s := range []string{"forwarded", "-ip", "remote-", "via", "-user", "cookie"} {
		if strings.Contains(h, s) {
			return true
		}
	}
	return false
}

// repeat is true for the same error from the same actor within two seconds of its first sighting.
func (c *Client) repeat(typ, msg string, exs []map[string]any, user, device string) bool {
	key := typ + "\x00" + msg + "\x00" + user + "\x00" + device
	if fr, _ := exs[0]["stack"].([]map[string]any); len(fr) > 0 {
		key += "\x00" + fmt.Sprint(fr[len(fr)-1]["function"])
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if first, ok := c.seen[key]; ok && now.Sub(first) < 2*time.Second {
		return true
	}
	if len(c.seen) > 1000 {
		clear(c.seen)
	}
	c.seen[key] = now
	return false
}
