package admin

import (
	"embed"
	"io/fs"
	"net/http"
	"net/url"
	"path"
	"strings"
)

// uiFiles is the web UI: one page, one style sheet, one script, written for
// this package (no third-party code).
//
//go:embed ui/index.html ui/app.css ui/app.js
var uiFiles embed.FS

// uiTypes is every file the UI serves and its media type; any other name is
// a 404.
var uiTypes = map[string]string{
	"index.html": "text/html; charset=utf-8",
	"app.css":    "text/css; charset=utf-8",
	"app.js":     "text/javascript; charset=utf-8",
}

// uiCSP lets the page load only its own script and style sheet and talk
// only to its own origin: no inline script, no third-party host, no framing,
// no form posts.
const uiCSP = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// uiRedirect sends GET / and GET /ui to the page. The Location is relative,
// so it lands under whatever prefix the handler is mounted at.
func (h *handler[P]) uiRedirect(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r, ActionUI, Resource{File: "index.html"}) {
		return
	}
	loc := "ui/"
	if c, _ := r.Context().Value(callKey[P]{}).(*call[P]); c != nil && c.bare {
		loc = bareUILocation(r.RequestURI)
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Location", loc)
	w.WriteHeader(http.StatusFound)
}

// bareUILocation is the UI's address relative to a request for the mount
// prefix itself, read from the request line because StripPrefix removed
// the prefix from the URL: "/ops/admin" gives "./admin/ui/", and
// "/ops/admin/" (a prefix with its slash stripped) gives "./ui/". "./"
// keeps a segment with a colon from reading as a scheme. A request line
// that cannot be read gives "./ui/".
func bareUILocation(requestURI string) string {
	u, err := url.ParseRequestURI(requestURI)
	if err != nil {
		return "./ui/"
	}
	p := u.EscapedPath()
	seg := p[strings.LastIndex(p, "/")+1:]
	if seg == "" {
		return "./ui/"
	}
	return "./" + seg + "/ui/"
}

// uiFile serves one UI file, after Identify and Authorize like every route.
func (h *handler[P]) uiFile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("file")
	if name == "" {
		name = "index.html"
	}
	if !h.authorize(w, r, ActionUI, Resource{File: name}) {
		return
	}
	ctype, ok := uiTypes[name]
	if !ok {
		writeError(w, http.StatusNotFound, CodeNotFound, "no such UI file")
		return
	}
	body, err := fs.ReadFile(uiFiles, path.Join("ui", name))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	hd := w.Header()
	hd.Set("Content-Type", ctype)
	hd.Set("Content-Security-Policy", uiCSP)
	hd.Set("X-Content-Type-Options", "nosniff")
	hd.Set("X-Frame-Options", "DENY")
	hd.Set("Referrer-Policy", "no-referrer")
	hd.Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
