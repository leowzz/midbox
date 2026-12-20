package console

import (
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestMountedConsoleIndex(t *testing.T) {
	const index = `<meta name="midbox-base" content=""><script src="/assets/app.js"></script><link href="/favicon.svg">`
	fsys := fstest.MapFS{
		"index.html":    &fstest.MapFile{Data: []byte(index)},
		"assets/app.js": &fstest.MapFile{Data: []byte("fetch('/api/projects')")},
	}
	h := spaHandler(fsys, false)
	for _, tc := range []struct{ path, prefix, contains string }{
		{"/", "", index},
		{"/", "/tools/box/", `src="/tools/box/assets/app.js"`},
		{"/services/redis?tab=keys", "/box", `content="/box"`},
		{"/dashboard", "/box", `href="/box/favicon.svg"`},
		{"/assets/app.js", "/box", "fetch('/api/projects')"},
		{"/", "//other.invalid", index},
		{"/", "/a/../b", index},
		{"/", `/a" onclick="x`, index},
	} {
		r := httptest.NewRequest("GET", tc.path, nil)
		r.Header.Set("X-Forwarded-Prefix", tc.prefix)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), tc.contains) {
			t.Errorf("%+v got %s", tc, rec.Body)
		}
	}
}
