package tasalio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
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
	exs, own := c.exceptions(err, callers())
	return c.report(ctx, set, exs, pick(cl.Mechanism, "manual"), !own, cl)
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
	ex := map[string]any{"type": "Message", "value": clip(msg, 8192+1024)}
	if fr := c.frames(callers()); len(fr) > 0 {
		ex["stack"] = fr
	}
	return c.report(ctx, set, []map[string]any{ex}, pick(cl.Mechanism, "manual"), true, cl)
}

func (c *Client) capturePanic(ctx context.Context, p any, tags map[string]string) string {
	set := c.now()
	if set == nil || p == http.ErrAbortHandler {
		return ""
	}
	site := panicSite(callers())
	var exs []map[string]any
	if err, ok := p.(error); ok {
		if disconnected(err) {
			c.debug("a panic from a client that went away was not reported: " + err.Error())
			return ""
		}
		exs, _ = c.exceptions(err, site)
	} else {
		ex := map[string]any{"type": "panic", "value": clip(fmt.Sprint(p), 8192+1024)}
		if fr := c.frames(site); len(fr) > 0 {
			ex["stack"] = fr
		}
		exs = []map[string]any{ex}
	}
	return c.report(ctx, set, exs, "panic", false, Call{Unhandled: true, Tags: tags})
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
		if nilPointer(e) {
			return
		}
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

// exceptions are err and its causes, each with the stack it carries. own is false when err carries none
// and got the capture site's instead.
func (c *Client) exceptions(err error, site []uintptr) (out []map[string]any, own bool) {
	for i, e := range chain(err) {
		ex := map[string]any{"type": reflect.TypeOf(e).String(), "value": clip(message(e), 8192+1024)}
		pcs := stackOf(e)
		if i == 0 {
			if own = pcs != nil; !own {
				pcs = site
			}
		}
		if fr := c.frames(pcs); len(fr) > 0 {
			ex["stack"] = fr
		}
		out = append(out, ex)
	}
	return out, own
}

// message is the error's text with the URL a *url.Error names reduced.
func message(e error) string {
	if nilPointer(e) {
		return "<nil>"
	}
	msg := e.Error()
	var ue *url.Error
	if errors.As(e, &ue) {
		msg = strings.ReplaceAll(msg, ue.URL, reduceURL(ue.URL))
	}
	return msg
}

// nilPointer is a nil pointer in an error interface: not a nil error, but most of its methods would dereference it.
func nilPointer(e error) bool {
	v := reflect.ValueOf(e)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// stackOf reads a stack an error carries itself, the way the common error packages expose it:
// Callers() []uintptr, StackTrace() (pkg/errors), StackFrames() (go-errors), GetStackTracer() (pingcap).
func stackOf(e error) []uintptr {
	if nilPointer(e) {
		return nil
	}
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
		for i := 0; i < list.Len() && i < 512; i++ {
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

var mainModule, depModules = func() (string, []string) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "", nil
	}
	var deps []string
	for _, d := range info.Deps {
		deps = append(deps, d.Path)
	}
	return info.Main.Path, deps
}()

// within says pkg is the module path or a package in it.
func within(pkg, module string) bool {
	return pkg == module || strings.HasPrefix(pkg, module+"/")
}

func ours(fn string) bool {
	for _, p := range []string{"runtime.", "log/slog.", "github.com/tasalio/go.", "github.com/tasalio/go/", "go.uber.org/zap", "github.com/rs/zerolog"} {
		if strings.HasPrefix(fn, p) {
			return true
		}
	}
	return false
}

// frames are crash last, at most 50, without the runtime's and the SDK's own. A stack an error
// brought itself is read no deeper than 512 calls.
func (c *Client) frames(pcs []uintptr) []map[string]any {
	if len(pcs) == 0 {
		return nil
	}
	pcs = pcs[:min(len(pcs), 512)]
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
	// The linker writes a dot in an import path's last element as %2e (gopkg.in/yaml%2ev3).
	module = strings.ReplaceAll(module, "%2e", ".")
	first, _, _ := strings.Cut(module, "/")
	// Under -trimpath or vendoring a dependency's file path looks like the app's own, so the build's module list decides.
	inApp := mainModule != "" && within(module, mainModule) || module == "main" ||
		strings.Contains(first, ".") && !slices.ContainsFunc(depModules, func(d string) bool { return within(module, d) }) &&
			!strings.Contains(f.File, "/pkg/mod/") && !strings.Contains(f.File, "/vendor/") && !strings.Contains(f.File, "@v")
	out := map[string]any{"file": f.File, "line": f.Line, "function": function, "module": module, "in_app": inApp}
	if n := c.contextLines; inApp && n > 0 {
		if src := source(f.File); f.Line > 0 && f.Line <= len(src.lines) {
			i := f.Line - 1
			out["pre_context"] = src.read(max(0, i-n), i)
			out["context_line"] = src.read(i, i+1)[0]
			out["post_context"] = src.read(i+1, min(len(src.lines), i+1+n))
		}
	}
	return out
}

// sourceFile is a file's lines, each cut to 256 bytes and passed through the value patterns the first time it is sent.
type sourceFile struct {
	mu      sync.Mutex
	lines   []string
	checked []bool
}

func (f *sourceFile) read(from, to int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, to-from)
	for i := from; i < to; i++ {
		if !f.checked[i] {
			f.lines[i], f.checked[i] = patterns(clip(f.lines[i], 256)), true
		}
		out = append(out, f.lines[i])
	}
	return out
}

var sources sync.Map

// source is a file read once: no lines when it is not a regular file (a FIFO would block), is over 2 MB or cannot be read.
func source(file string) *sourceFile {
	if v, ok := sources.Load(file); ok {
		return v.(*sourceFile)
	}
	src := &sourceFile{}
	if st, err := os.Stat(file); err == nil && st.Mode().IsRegular() && st.Size() <= 2<<20 {
		if b, err := os.ReadFile(file); err == nil {
			for _, l := range bytes.Split(b, []byte("\n")) {
				src.lines = append(src.lines, strings.TrimRight(string(l), "\r"))
			}
			src.checked = make([]bool, len(src.lines))
		}
	}
	v, _ := sources.LoadOrStore(file, src)
	return v.(*sourceFile)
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
	shape := shapeOf(exs[0], synthetic)
	if c.repeat(shape + "\x00" + user + "\x00" + device) {
		c.q.count("deduplicated", "error", 1)
		return ""
	}
	if c.storm(shape) {
		c.warn("error-valve", "an error is being captured more than MaxErrorsPerMinute times a minute; the rest are dropped")
		c.q.count("ratelimit", "error", 1)
		return ""
	}
	level := call.Level
	if level == "" {
		level = "error"
	}
	id := c.eventID(call)
	item := map[string]any{"event_id": id, "timestamp": stamp(call.Timestamp), "level": level, "release": c.release, "environment": c.environment,
		"exceptions": exs, "mechanism": map[string]any{"type": mech, "handled": !call.Unhandled, "synthetic": synthetic}}
	put(item, "user_id", user)
	put(item, "device_id", device)
	put(item, "session_id", session)
	trace, span, _ := c.traceOf(ctx)
	put(item, "trace_id", trace)
	put(item, "span_id", span)

	s.mu.Lock()
	tags := make(map[string]any, len(s.tags)+len(call.Tags))
	for k, v := range s.tags {
		tags[k] = v
	}
	extra := make(map[string]any, len(s.extra)+len(call.Context)+1)
	maps.Copy(extra, s.extra)
	crumbs := slices.Clone(s.crumbs)
	req, route := s.req, s.route
	s.mu.Unlock()
	for k, v := range call.Tags {
		tags[k] = v
	}
	maps.Copy(extra, call.Context)
	rt := route.get()
	if rt != "" {
		extra["$route"] = rt
	}
	if len(tags) > 0 {
		item["tags"] = tags
	}
	if len(extra) > 0 {
		item["context"] = extra
	}
	if len(crumbs) > 0 {
		item["breadcrumbs"] = crumbs
	}
	if req != nil {
		item["request"] = c.request(req, rt)
	}
	if item = c.finish(item, c.o.BeforeSend, "BeforeSend", "error", (*scrubber).problem); item == nil {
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

// shapeOf is what makes two errors the same error: type, message and the function that raised it. A stack
// taken where the error was captured says nothing of where it arose, so one failure the app and a
// framework adapter both report is still one.
func shapeOf(ex map[string]any, synthetic bool) string {
	shape := fmt.Sprint(ex["type"], "\x00", ex["value"])
	if fr, _ := ex["stack"].([]map[string]any); len(fr) > 0 && !synthetic {
		shape += "\x00" + fmt.Sprint(fr[len(fr)-1]["function"])
	}
	return shape
}

// problem is a /v1/errors item.
func (s *scrubber) problem(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "event_id", "timestamp", "level", "release", "environment", "user_id", "device_id", "session_id", "trace_id", "span_id":
			out[k] = plain(v, 255)
		case "exceptions":
			out[k] = each(v, 5, s.exception)
		case "breadcrumbs":
			out[k] = each(v, 50, s.crumb)
		case "tags":
			out[k] = s.tags(v)
		case "context", "mechanism":
			out[k] = s.value(v, 255, 1)
		case "request":
			out[k] = s.request(v)
		default:
			out[k] = s.extra(v)
		}
	}
	return out
}

// each shapes the records of a list, at most limit of them, whether the SDK or a hook made it.
func each(v any, limit int, shape func(map[string]any) map[string]any) []map[string]any {
	var out []map[string]any
	switch list := v.(type) {
	case []map[string]any:
		for _, m := range list {
			out = append(out, shape(m))
		}
	case []any:
		for _, e := range list {
			if m, ok := e.(map[string]any); ok {
				out = append(out, shape(m))
			}
		}
	}
	return out[:min(len(out), limit)]
}

func (s *scrubber) exception(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "type":
			out[k] = plain(v, 256)
		case "value":
			out[k] = s.text(v, 8192)
		case "stack":
			out[k] = each(v, 50, s.frame)
		default:
			out[k] = s.extra(v)
		}
	}
	return out
}

func (s *scrubber) frame(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "file", "function", "module":
			out[k] = plain(v, 512)
		case "context_line":
			if line, ok := v.(string); ok {
				out[k] = s.lines([]string{line})[0]
			}
		case "pre_context", "post_context":
			switch lines := v.(type) {
			case []string:
				out[k] = s.lines(lines)
			case []any:
				text := make([]string, 0, len(lines))
				for _, l := range lines {
					line, _ := l.(string)
					text = append(text, line)
				}
				out[k] = s.lines(text)
			}
		default:
			out[k] = s.value(v, 255, 4)
		}
	}
	return out
}

// lines are source lines. Untouched by a hook they are as source() filtered them, and only the client's own values are left to mask.
func (s *scrubber) lines(in []string) []string {
	out := make([]string, len(in))
	for i, line := range in {
		switch {
		case !s.redact:
			out[i] = clip(line, 256+1024)
		case s.fresh:
			out[i] = clip(s.c.literal(line), 256)
		default:
			out[i] = s.c.text(line, 256)
		}
	}
	return out
}

// tags are at most 32 strings, a value under a key on the redaction list filtered.
func (s *scrubber) tags(v any) map[string]any {
	in, _ := s.value(v, 200, 3).(map[string]any)
	out := make(map[string]any, min(len(in), 32))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		if len(out) == 32 {
			break
		}
		switch value := in[k].(type) {
		case string:
			out[clip(k, 32)] = value
		case map[string]any, []any, nil:
		default:
			out[clip(k, 32)] = fmt.Sprint(value)
		}
	}
	return out
}

// repeat is true for the same error from the same actor within two seconds of its first sighting.
func (c *Client) repeat(key string) bool {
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

type errorShape struct {
	since, last time.Time
	n           int
}

// storm is true once one error shape, whoever met it, was sent MaxErrorsPerMinute times this minute. It follows 50 shapes.
func (c *Client) storm(shape string) bool {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.shapes[shape]
	if e == nil {
		if len(c.shapes) >= 50 {
			oldest := ""
			for k, v := range c.shapes {
				if oldest == "" || v.last.Before(c.shapes[oldest].last) {
					oldest = k
				}
			}
			delete(c.shapes, oldest)
		}
		e = &errorShape{since: now}
		c.shapes[shape] = e
	}
	if now.Sub(e.since) >= time.Minute {
		e.since, e.n = now, 0
	}
	e.last = now
	e.n++
	return e.n > c.maxErrors
}
