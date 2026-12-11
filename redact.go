package tasalio

import (
	"cmp"
	"os"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// valuePattern is one entry of contracts/redact-patterns.json.
type valuePattern struct {
	name, replace, check string
	re                   *regexp.Regexp
}

var (
	mask          = "[Filtered]"
	minRedact     = 8
	valuePatterns []valuePattern
	builtinKeys   [][]string
)

// rulesOut says when a pattern cannot match, cheaply: a regular expression costs microseconds a string,
// and nearly every string holds no secret. Each is a necessary condition of the pattern it is named for;
// TestPrefiltersFollowTheContract fails when the contract's pattern changes under one.
var rulesOut = map[string]func(string) bool{
	"pem_private_key": func(s string) bool { return !strings.Contains(s, "PRIVATE KEY-----") },
	"url_userinfo":    func(s string) bool { return !strings.Contains(s, "://") || !strings.Contains(s, "@") },
	"query_secret":    func(s string) bool { return !strings.Contains(s, "=") || !strings.ContainsAny(s, "?&#;") },
	"assigned_secret": func(s string) bool {
		return !strings.ContainsAny(s, ":=") || !holdsFold(s, "pass", "secret", "key", "token", "credential")
	},
	"jwt": func(s string) bool { return !strings.Contains(s, "eyJ") },
	"vendor_key": func(s string) bool {
		for _, mark := range []string{"k_live_", "k_test_", "_sk_", "sk-", "AKIA", "ASIA", "AIza", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "glpat-", "xox", "shp", "npm_", "SG."} {
			if strings.Contains(s, mark) {
				return false
			}
		}
		return true
	},
	"auth_scheme": func(s string) bool { return !holdsFold(s, "bearer", "basic") },
	"card": func(s string) bool {
		digits := 0
		for i := 0; i < len(s); i++ {
			if s[i] >= '0' && s[i] <= '9' {
				digits++
			}
		}
		return digits < 13
	},
	"iban": func(s string) bool {
		for i := 0; i+4 <= len(s); i++ {
			if upper(s[i]) && upper(s[i+1]) && digit(s[i+2]) && digit(s[i+3]) {
				return false
			}
		}
		return true
	},
}

func digit(b byte) bool { return b >= '0' && b <= '9' }
func upper(b byte) bool { return b >= 'A' && b <= 'Z' }

// holdsFold is true when s holds one of the lowercase words, in any case.
func holdsFold(s string, words ...string) bool {
	for _, w := range words {
		for i := 0; i+len(w) <= len(s); i++ {
			if s[i]|0x20 == w[0] && strings.EqualFold(s[i:i+len(w)], w) {
				return true
			}
		}
	}
	return false
}

// passes runs a pattern's check on one match; m holds the match's and its groups' offsets in s.
func passes(check, s string, m []int) bool {
	switch check {
	case "":
		return true
	case "credential":
		if len(m) < 6 || m[4] < 0 {
			return false
		}
		g := s[m[4]:m[5]]
		return strings.ContainsAny(g, "0123456789._~+/=-") || strings.ContainsFunc(g[1:], unicode.IsUpper) && strings.ContainsFunc(g, unicode.IsLower)
	case "luhn":
		if m[0] >= 2 && s[m[0]-1] == '.' && digit(s[m[0]-2]) || m[1]+1 < len(s) && s[m[1]] == '.' && digit(s[m[1]+1]) {
			return false
		}
		sum, n := 0, 0
		for i := m[1] - 1; i >= m[0]; i-- {
			if !digit(s[i]) {
				continue
			}
			d := int(s[i] - '0')
			if n%2 == 1 {
				if d *= 2; d > 9 {
					d -= 9
				}
			}
			sum += d
			n++
		}
		return n >= 13 && n <= 19 && sum%10 == 0
	case "iban_mod97":
		iban := strings.ReplaceAll(s[m[0]:m[1]], " ", "")
		if len(iban) < 15 || len(iban) > 34 {
			return false
		}
		rem := 0
		for _, ch := range []byte(iban[4:] + iban[:4]) {
			if digit(ch) {
				rem = (rem*10 + int(ch-'0')) % 97
			} else {
				rem = (rem*100 + int(ch-'A') + 10) % 97
			}
		}
		return rem == 1
	}
	return false
}

func (p *valuePattern) apply(s string) string {
	if out := rulesOut[p.name]; out != nil && out(s) {
		return s
	}
	var b []byte
	last := 0
	for _, m := range p.re.FindAllStringSubmatchIndex(s, -1) {
		if !passes(p.check, s, m) {
			continue
		}
		b = append(b, s[last:m[0]]...)
		b = p.re.ExpandString(b, p.replace, s, m)
		last = m[1]
	}
	if b == nil {
		return s
	}
	return string(append(b, s[last:]...))
}

// patterns is s with every match of the value patterns masked (spec section 19.3).
func patterns(s string) string {
	if len(s) < minRedact {
		return s
	}
	for i := range valuePatterns {
		s = valuePatterns[i].apply(s)
	}
	return s
}

// literal is s with the client's own secret values masked.
func (c *Client) literal(s string) string {
	for _, v := range c.literals {
		if strings.Contains(s, v) {
			s = strings.ReplaceAll(s, v, mask)
		}
	}
	return s
}

func (c *Client) redactText(s string) string { return patterns(c.literal(s)) }

// text is s redacted and cut to limit bytes. The cut comes last, so a secret that straddles it is still caught.
func (c *Client) text(s string, limit int) string {
	return clip(c.redactText(clip(s, limit+1024)), limit)
}

// keyRule is one RedactedKeys entry: words matched as a run of the key's words, or /a pattern/ matched anywhere in it.
func keyRule(entry string) ([]string, *regexp.Regexp) {
	if end := strings.LastIndex(entry, "/"); end > 0 && entry[0] == '/' && strings.Trim(entry[end+1:], "ims") == "" {
		expr := entry[1:end]
		if flags := entry[end+1:]; flags != "" {
			expr = "(?" + flags + ")" + expr
		}
		if re, err := regexp.Compile(expr); err == nil {
			return nil, re
		}
	}
	return words(entry), nil
}

func runOf(key []string, rules [][]string) bool {
	for _, r := range rules {
		for i := 0; i+len(r) <= len(key); i++ {
			if slices.Equal(key[i:i+len(r)], r) {
				return true
			}
		}
	}
	return false
}

// redacted is true for a key whose value is never sent (spec section 19.2). An app has few keys, so the answer is kept.
func (c *Client) redacted(key string) bool {
	c.keyMu.RLock()
	hit, ok := c.keySeen[key]
	c.keyMu.RUnlock()
	if ok {
		return hit
	}
	w := words(key)
	hit = runOf(w, builtinKeys) || runOf(w, c.redact)
	for _, re := range c.redactRe {
		hit = hit || re.MatchString(key)
	}
	c.keyMu.Lock()
	if c.keySeen == nil {
		c.keySeen = map[string]bool{}
	}
	if len(c.keySeen) < 4096 {
		c.keySeen[key] = hit
	}
	c.keyMu.Unlock()
	return hit
}

// literal values are RedactValues, the client's own key, and with RedactEnvValues the values of
// environment variables named like secrets. The longest goes first, so one inside another leaves no tail.
func (c *Client) setLiterals(env bool) {
	values := append([]string{c.key}, c.o.RedactValues...)
	if env {
		for _, pair := range os.Environ() {
			name, value, _ := strings.Cut(pair, "=")
			// The working directory matches pwd, and would filter every path in every stack.
			if name != "PWD" && name != "OLDPWD" && len(value) >= 12 && strings.Trim(value, "0123456789") != "" && c.redacted(name) {
				values = append(values, value)
			}
		}
	}
	slices.SortFunc(values, func(a, b string) int { return cmp.Or(len(b)-len(a), strings.Compare(a, b)) })
	for _, v := range slices.Compact(values) {
		if len(v) >= minRedact {
			c.literals = append(c.literals, v)
		}
	}
}
