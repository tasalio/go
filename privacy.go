package tasalio

import (
	"maps"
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
)

// request is an error's request block (spec section 19): the route or the reduced path, and the headers.
func (c *Client) request(r *http.Request, route string) map[string]any {
	h := http.Header{}
	maps.Copy(h, r.Header)
	if r.Host != "" {
		h.Set("Host", r.Host)
	}
	headers := map[string]any{}
	for k, v := range h {
		name := strings.ToLower(k)
		if len(headers) == 50 {
			break
		}
		if !c.o.SendDefaultPii && !slices.Contains(safeHeaders, name) {
			continue
		}
		value := strings.Join(v, ", ")
		if name == "referer" {
			value = reduceURL(value)
		} else if sensitiveHeader.MatchString(name) || c.redacted(k) {
			value = "[Filtered]"
		}
		headers[clip(k, 128)] = clip(value, 1024)
	}
	if route == "" && r.URL != nil {
		route = reducePath(r.URL.Path)
	}
	return map[string]any{"method": r.Method, "url": clip(route, 1024), "headers": headers}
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
