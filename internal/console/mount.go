package console

import (
	"bytes"
	"regexp"
	"strings"
)

var mountPath = regexp.MustCompile(`^(/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*)+$`)

// mountedIndex handles a proxy that strips a path prefix. Restrict the
// replacement to known HTML attributes, never JS bundles or user responses.
func mountedIndex(index []byte, prefix string) []byte {
	prefix = strings.TrimSuffix(prefix, "/")
	if len(prefix) > 256 || !mountPath.MatchString(prefix) {
		return index
	}
	html := bytes.ReplaceAll(index, []byte(`name="midbox-base" content=""`), []byte(`name="midbox-base" content="`+prefix+`"`))
	for _, attr := range []string{`src="/assets/`, `href="/assets/`, `href="/favicon.svg"`} {
		html = bytes.ReplaceAll(html, []byte(attr), []byte(strings.Replace(attr, `="/`, `="`+prefix+`/`, 1)))
	}
	return html
}
