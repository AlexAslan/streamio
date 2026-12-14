package rangeio

import (
	"net/url"
	"strings"
)

// Redact returns rawURL as a display name: scheme, host and path, with the user info, query and
// fragment removed, or a fixed placeholder if rawURL cannot be parsed.
func Redact(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" {
		// A string that does not parse may still hold a signature, so none of it is echoed.
		return "invalid-url"
	}

	var b strings.Builder
	b.WriteString(u.Scheme)
	b.WriteString("://")
	b.WriteString(u.Host)
	b.WriteString(u.EscapedPath())
	return b.String()
}
