package admin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/internal/hostkit"
)

// DefaultMaxBody bounds a write's JSON body.
const DefaultMaxBody = 1 << 20

// DefaultReadTimeout is how long a read may take (WithReadTimeout).
const DefaultReadTimeout = 30 * time.Second

// HandlerOption is an option of NewHandler.
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	log     *slog.Logger
	maxBody int64
	audit   AuditSink
	clock   clock.Clock
	// cursorKey seals list cursors; cursor is built from it (nil without
	// an Authorize, when no list is ever answered).
	cursorKey []byte
	cursor    *cursorSealer
	prune     int // the checked prune's bound (WithPruneBound)
	read      time.Duration
}

// WithCursorKey sets the key that seals the next of every list, which could
// else name a hidden run. It is required with an Authorize and must be secret
// bytes, at least MinCursorKey long: an empty or short key, as an unset
// environment variable gives, is refused. Give every process behind one address
// the same key. A next that was sealed with another one, or a plain run id in its
// place, is answered 400.
func WithCursorKey(key []byte) HandlerOption {
	return func(c *handlerConfig) { c.cursorKey = slices.Clone(key) }
}

// WithLogger sets where the handler logs errors it does not show the
// client. Without it they go to slog.Default, as that is when NewHandler is called. nil
// discards them.
func WithLogger(l *slog.Logger) HandlerOption {
	return func(c *handlerConfig) {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		c.log = l
	}
}

// WithMaxBody bounds a write's JSON body; 0: DefaultMaxBody.
func WithMaxBody(n int64) HandlerOption { return func(c *handlerConfig) { c.maxBody = n } }

// WithReadTimeout bounds one read (GET or HEAD), so that a store that hangs
// gives an error and not a page that loads for ever: the ctx that Identify,
// Authorize and the store are given ends after d, and the read is answered
// 504 with CodeTimeout. What does not listen to its ctx is not cut off: on
// SQLite a statement that has begun runs to its end. Zero or less:
// DefaultReadTimeout. A write has no bound of its own: cut off, nobody could
// say whether it happened.
func WithReadTimeout(d time.Duration) HandlerOption { return func(c *handlerConfig) { c.read = d } }

// WithAudit sends every write, allowed or refused, to sink: a write refused
// before its action is known (the API closed, no identity, not JSON, a
// body that does not decode) has an empty Action and its Method and Path;
// one refused before Identify answered has a nil Who.
func WithAudit(sink AuditSink) HandlerOption { return func(c *handlerConfig) { c.audit = sink } }

// WithClock sets the clock of audit entries; nil: the wall clock. A prune's
// margin is measured on the backend's clock, not this one.
func WithClock(c clock.Clock) HandlerOption { return func(h *handlerConfig) { h.clock = c } }

// WithPruneBound sets how many runs may have ended before the time of a prune
// over HTTP (MaxPruneCheck by default). Each of them is checked against the
// caller first, and one that is hidden refuses the whole prune with 403. With
// more than the bound the answer is 409: ask with an earlier time. Zero or less
// keeps the default.
func WithPruneBound(n int) HandlerOption { return func(h *handlerConfig) { h.prune = n } }

type handler[P any] struct {
	a    *Admin
	auth Auth[P]
	cfg  handlerConfig
	mux  *http.ServeMux
}

// NewHandler serves the JSON API and the web page of a. Mount it twice, for the
// prefix with and without its slash, with the prefix cut off:
//
//	mux.Handle("/admin", http.StripPrefix("/admin", h))
//	mux.Handle("/admin/", http.StripPrefix("/admin", h))
//
// A handler with a nil Identify or Authorize refuses every request. One with an
// Authorize needs WithCursorKey, and is not made without it: the error matches
// workflow.ErrMisuse.
func NewHandler[P any](a *Admin, auth Auth[P], opts ...HandlerOption) (http.Handler, error) {
	cfg := handlerConfig{maxBody: DefaultMaxBody, clock: clock.Real{}, log: slog.Default()}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	cfg.log = hostkit.KeptLog(cfg.log)
	if cfg.maxBody <= 0 {
		cfg.maxBody = DefaultMaxBody
	}
	if cfg.read <= 0 {
		cfg.read = DefaultReadTimeout
	}
	if cfg.clock == nil {
		cfg.clock = clock.Real{}
	}
	if cfg.prune <= 0 {
		cfg.prune = MaxPruneCheck
	}
	if auth.Authorize != nil { // without it every route is refused: no cursor is ever made
		sealer, err := newCursorSealer(cfg.cursorKey)
		if err != nil {
			return nil, err
		}
		cfg.cursor = sealer
	}
	h := &handler[P]{a: a, auth: auth, cfg: cfg, mux: http.NewServeMux()}
	h.routes()
	return h, nil
}

// call is one request's state: who, and what Authorize was asked.
type call[P any] struct {
	who P
	// identified is set once Identify named who. Without it nobody asked:
	// Authorize is not called, and the audit entry has a nil Who.
	identified bool

	action  Action
	res     Resource
	allowed bool
	err     string
	// bare is set when the request path was empty: the handler is mounted
	// with http.StripPrefix on a prefix without a trailing slash and was
	// asked for the prefix itself ("/admin").
	bare bool
}

type callKey[P any] struct{}

// callOf is the state of r's call. A request that did not come through
// ServeHTTP has none, so it gets one that names nobody.
func (h *handler[P]) callOf(r *http.Request) *call[P] {
	if c, ok := r.Context().Value(callKey[P]{}).(*call[P]); ok {
		return c
	}
	return &call[P]{}
}

// recordError keeps an operation's error for the audit.
func (h *handler[P]) recordError(r *http.Request, err error) { h.callOf(r).err = err.Error() }

// ServeHTTP is the gate: closed without Auth, 401 without an identity, 415
// for a write that is not JSON; then the routes.
func (h *handler[P]) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	write := r.Method != http.MethodGet && r.Method != http.MethodHead
	if h.auth.Identify == nil || h.auth.Authorize == nil {
		writeError(w, http.StatusForbidden, CodeForbidden, "the admin API is closed: Auth.Identify and Auth.Authorize are not set")
		if write {
			h.audit(r, &call[P]{err: "the admin API is closed"}, http.StatusForbidden)
		}
		return
	}
	if !write {
		ctx, cancel := context.WithTimeout(r.Context(), h.cfg.read)
		defer cancel()
		r = r.WithContext(ctx)
		w = &readAnswer{ResponseWriter: w, ctx: ctx, late: func() {
			h.cfg.log.Error("admin: a read took too long", "path", r.URL.Path, "limit", h.cfg.read)
		}}
	}
	who, err := h.identify(r)
	if err != nil {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "authentication required")
		if write {
			h.audit(r, &call[P]{err: "no identity: " + err.Error()}, http.StatusUnauthorized)
		}
		return
	}
	if write {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if r.Method != http.MethodDelete && (err != nil || mt != "application/json") {
			writeError(w, http.StatusUnsupportedMediaType, CodeMediaType, "writes need Content-Type: application/json")
			h.audit(r, &call[P]{who: who, identified: true, err: "not JSON"}, http.StatusUnsupportedMediaType)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, h.cfg.maxBody)
	}
	c := &call[P]{who: who, identified: true}
	if r.URL.Path == "" {
		// ServeMux would answer an empty path with a redirect to "/", which
		// leaves the mount; GET / answers it with a redirect to the UI
		// under the mount instead (uiRedirect).
		c.bare = true
		r = r.Clone(r.Context())
		r.URL.Path, r.URL.RawPath = "/", ""
	}
	sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	h.mux.ServeHTTP(sw, r.WithContext(context.WithValue(r.Context(), callKey[P]{}, c)))
	if (c.action != "" && !c.action.ReadOnly()) || (c.action == "" && write) {
		h.audit(r, c, sw.status)
	}
}

// identify calls Identify; a panic is anonymous.
func (h *handler[P]) identify(r *http.Request) (who P, err error) {
	defer func() {
		if p := recover(); p != nil {
			h.cfg.log.Error("admin: Identify panicked", "panic", fmt.Sprint(p))
			err = errors.New("admin: Identify panicked")
		}
	}()
	return h.auth.Identify(r)
}

// authorize asks Authorize; on refusal it answers 403 and returns false.
func (h *handler[P]) authorize(w http.ResponseWriter, r *http.Request, action Action, res Resource) bool {
	c := h.callOf(r)
	c.action, c.res = action, res
	if err := h.callAuthorize(r, c, action, res); err != nil {
		h.recordError(r, err)
		writeError(w, http.StatusForbidden, CodeForbidden, "not allowed: "+string(action))
		return false
	}
	c.allowed = true
	return true
}

// callAuthorize runs Authorize, a panic counting as a refusal. A call that
// names nobody is refused here, without asking.
func (h *handler[P]) callAuthorize(r *http.Request, c *call[P], action Action, res Resource) (err error) {
	if !c.identified {
		return errors.New("admin: the request has no caller")
	}
	defer func() {
		if p := recover(); p != nil {
			h.cfg.log.Error("admin: Authorize panicked", "action", string(action), "panic", fmt.Sprint(p))
			err = errors.New("admin: Authorize panicked")
		}
	}()
	return h.auth.Authorize(r.Context(), Request[P]{Who: c.who, Action: action, Resource: res, HTTP: r})
}

// isAllowed asks Authorize about a second action of the same call, one that only
// decides what the answer shows: a refusal is not written or audited.
func (h *handler[P]) isAllowed(r *http.Request, action Action, res Resource) bool {
	return h.callAuthorize(r, h.callOf(r), action, res) == nil
}

// callerName is the caller's name for a version log.
func (h *handler[P]) callerName(r *http.Request) string {
	if h.auth.Name == nil {
		return "admin"
	}
	return h.auth.Name(h.callOf(r).who)
}

// recordAllowed records, for the audit, an action Authorize allowed through isAllowed.
func (h *handler[P]) recordAllowed(r *http.Request, action Action, res Resource) {
	c := h.callOf(r)
	c.action, c.res, c.allowed = action, res, true
}
