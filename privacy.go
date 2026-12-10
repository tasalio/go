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

// request is an error's request block (spec section 19.4): the route or the reduced path, and the headers
// that may be sent: the seven safe ones and RequestHeaders, or all of them with SendDefaultPii.
func (c *Client) request(r *http.Request, route string) map[string]any {
	headers := map[string]any{}
	for k, v := range r.Header {
		name := strings.ToLower(k)
		if len(headers) == 50 {
			break
		}
		if !c.o.SendDefaultPii && (addressHeader.MatchString(name) || !slices.Contains(safeHeaders, name) && !slices.Contains(c.headers, name)) {
			continue
		}
		if value := strings.Join(v, ", "); name == "referer" {
			headers[k] = reduceURL(value)
		} else {
			headers[k] = value
		}
	}
	if r.Host != "" {
		headers["Host"] = r.Host
	}
	if route == "" && r.URL != nil {
		route = reducePath(r.URL.Path)
	}
	return map[string]any{"method": r.Method, "url": route, "headers": headers}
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
