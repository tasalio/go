package tasalio

import (
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

var (
	safeHeaders     = []string{"accept", "accept-language", "content-length", "content-type", "host", "referer", "user-agent"}
	sensitiveHeader = regexp.MustCompile(`auth|token|secret|password|passwd|pwd|key|jwt|bearer|sso|saml|csrf|xsrf|credential|session|sid|identity|signature|cookie`)
	addressHeader   = regexp.MustCompile(`forwarded|(^|-)ip(v6)?$|remote-addr`)
)

// snapshot is what an error may tell of r, copied when the request starts: the app may change its
// headers while another goroutine reports. Headers are the seven safe ones and RequestHeaders, or all
// of them with SendDefaultPii.
func (c *Client) snapshot(r *http.Request) *request {
	out := &request{method: r.Method, host: r.Host}
	if r.URL != nil {
		out.path = r.URL.Path
	}
	for k, v := range r.Header {
		named := func(s string) bool { return strings.EqualFold(s, k) }
		if c.o.SendDefaultPii || slices.ContainsFunc(safeHeaders, named) || slices.ContainsFunc(c.headers, named) && !addressHeader.MatchString(strings.ToLower(k)) {
			out.headers = append(out.headers, [2]string{k, strings.Join(v, ", ")})
		}
	}
	return out
}

// request is an error's request block (spec section 19.4): the route or the reduced path, and the headers.
func (c *Client) request(r *request, route string) map[string]any {
	headers := make(map[string]any, len(r.headers)+1)
	for _, h := range r.headers {
		if len(headers) == 50 {
			break
		}
		if strings.EqualFold(h[0], "referer") {
			headers[h[0]] = reduceURL(h[1])
		} else {
			headers[h[0]] = h[1]
		}
	}
	if r.host != "" {
		headers["Host"] = r.host
	}
	if route == "" {
		route = reducePath(r.path)
	}
	return map[string]any{"method": r.method, "url": route, "headers": headers}
}

// request filters the headers named like secrets, whichever list let them in.
func (s *scrubber) request(v any) any {
	in, ok := v.(map[string]any)
	if !ok {
		return s.extra(v)
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch k {
		case "method":
			out[k] = plain(v, 32)
		case "url":
			out[k] = s.text(v, 1024)
		case "headers":
			in, _ := v.(map[string]any)
			headers := make(map[string]any, len(in))
			for name, value := range in {
				if s.redact && (sensitiveHeader.MatchString(strings.ToLower(name)) || s.c.redacted(name)) {
					value = mask
				}
				headers[clip(name, 128)] = s.text(value, 1024)
			}
			out[k] = headers
		default:
			out[k] = s.extra(v)
		}
	}
	return out
}

// reducePath drops the query and fragment and turns each segment that holds an id, an email or a token into *.
func reducePath(p string) string {
	p, _, _ = strings.Cut(p, "?")
	p, _, _ = strings.Cut(p, "#")
	segments := strings.Split(p, "/")
	for i, s := range segments {
		d, err := url.PathUnescape(s)
		if err != nil {
			d = s
		}
		if d != "" && strings.Trim(d, "0123456789") == "" || strings.Contains(d, "@") ||
			utf8.RuneCountInString(d) >= 16 && (strings.ContainsAny(d, "0123456789") || strings.Trim(d, "0123456789abcdefABCDEF-") == "") {
			segments[i] = "*"
		}
	}
	return strings.Join(segments, "/")
}

// reduceURL drops the userinfo, query and fragment, and reduces the path.
func reduceURL(s string) string {
	i := strings.Index(s, "//")
	if i < 0 || strings.ContainsAny(s[:i], "/?#") {
		return reducePath(s)
	}
	end := len(s)
	if j := strings.IndexAny(s[i+2:], "/?#"); j >= 0 {
		end = i + 2 + j
	}
	authority := s[i+2 : end]
	if k := strings.LastIndex(authority, "@"); k >= 0 {
		authority = authority[k+1:]
	}
	return s[:i+2] + authority + reducePath(s[end:])
}
