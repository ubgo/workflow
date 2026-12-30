package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// The error codes of the JSON API: {"error":{"code":..., "message":...}}.
const (
	CodeForbidden    = "forbidden"
	CodeUnauthorized = "unauthorized"
	CodeMediaType    = "media_type"
	CodeInvalid      = "invalid"
	CodeNotFound     = "not_found"
	CodeConflict     = "conflict"
	CodeUnsupported  = "unsupported"
	CodeTooLarge     = "too_large"
	CodeInternal     = "internal"
	CodeTimeout      = "timeout" // a read that took longer than WithReadTimeout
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

// WithCursorKey sets the key that seals every list cursor. It is required with an Authorize and must
// be secret bytes, at least MinCursorKey long (an empty or short key, as an
// unset environment variable gives, is refused). Give every replica behind
// one address the same key.
func WithCursorKey(key []byte) HandlerOption {
	return func(c *handlerConfig) { c.cursorKey = slices.Clone(key) }
}

// WithLogger sets where the handler logs errors it does not show the
// client; nil discards them.
func WithLogger(l *slog.Logger) HandlerOption {
	return func(c *handlerConfig) {
		if l == nil {
			l = slog.New(slog.NewTextHandler(io.Discard, nil))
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

// WithPruneBound sets how many runs may have ended before a checked prune's
// time (MaxPruneCheck by default); above it the prune is refused and an
// earlier time is asked for. Zero or less keeps the default.
func WithPruneBound(n int) HandlerOption { return func(h *handlerConfig) { h.prune = n } }

// AuditEntry is one write action as the audit sees it.
type AuditEntry struct {
	At       time.Time
	Who      any // the principal Identify returned; nil when there is none
	Method   string
	Path     string
	Action   Action // "" when the write was refused before its action was known
	Resource Resource
	Allowed  bool
	Status   int    // the HTTP status answered
	Err      string // the operation's error, unredacted: the audit is the server's
}

// AuditSink receives audit entries. It must not block for long.
type AuditSink func(ctx context.Context, e AuditEntry)

type handler[P any] struct {
	a    *Admin
	auth Auth[P]
	cfg  handlerConfig
	mux  *http.ServeMux
}

// NewHandler serves the JSON API and the UI of a. Mount it under any prefix
// with http.StripPrefix. With an Authorize set it needs WithCursorKey (a
// key of at least MinCursorKey bytes) and refuses to build without it.
func NewHandler[P any](a *Admin, auth Auth[P], opts ...HandlerOption) (http.Handler, error) {
	cfg := handlerConfig{maxBody: DefaultMaxBody, clock: clock.Real{}, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for _, o := range opts {
		o(&cfg)
	}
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
	who     P
	action  Action
	res     Resource
	allowed bool
	err     string
	// bare is set when the request path was empty: the handler is mounted
	// with http.StripPrefix on a prefix without a trailing slash and was
	// asked for the prefix itself ("/admin").
	bare bool
	// anon is set on a write refused before Identify answered: its audit
	// entry has a nil Who.
	anon bool
}

type callKey[P any] struct{}

// ServeHTTP is the gate: closed without Auth, 401 without an identity, 415
// for a write that is not JSON; then the routes.
func (h *handler[P]) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	write := r.Method != http.MethodGet && r.Method != http.MethodHead
	if h.auth.Identify == nil || h.auth.Authorize == nil {
		writeError(w, http.StatusForbidden, CodeForbidden, "the admin API is closed: Auth.Identify and Auth.Authorize are not set")
		if write {
			h.audit(r, &call[P]{anon: true, err: "the admin API is closed"}, http.StatusForbidden)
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
			h.audit(r, &call[P]{anon: true, err: "no identity: " + err.Error()}, http.StatusUnauthorized)
		}
		return
	}
	if write {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if r.Method != http.MethodDelete && (err != nil || mt != "application/json") {
			writeError(w, http.StatusUnsupportedMediaType, CodeMediaType, "writes need Content-Type: application/json")
			h.audit(r, &call[P]{who: who, err: "not JSON"}, http.StatusUnsupportedMediaType)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, h.cfg.maxBody)
	}
	c := &call[P]{who: who}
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

// audit sends one write to the audit sink, if there is one.
func (h *handler[P]) audit(r *http.Request, c *call[P], status int) {
	if h.cfg.audit == nil {
		return
	}
	var who any = c.who
	if c.anon {
		who = nil
	}
	h.cfg.audit(r.Context(), AuditEntry{At: h.cfg.clock.Now(), Who: who, Method: r.Method, Path: r.URL.Path,
		Action: c.action, Resource: c.res, Allowed: c.allowed, Status: status, Err: c.err})
}

// statusWriter keeps the status a route answered, for the audit.
type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (s *statusWriter) WriteHeader(code int) {
	if !s.wrote {
		s.status, s.wrote = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	s.wrote = true
	return s.ResponseWriter.Write(b)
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
	c, _ := r.Context().Value(callKey[P]{}).(*call[P])
	if c == nil { // unreachable: the gate sets it
		writeError(w, http.StatusForbidden, CodeForbidden, "not allowed")
		return false
	}
	c.action, c.res = action, res
	err := h.ask(r, c.who, action, res)
	if err != nil {
		c.err = err.Error()
		writeError(w, http.StatusForbidden, CodeForbidden, "not allowed: "+string(action))
		return false
	}
	c.allowed = true
	return true
}

// ask runs Authorize, a panic counting as a refusal.
func (h *handler[P]) ask(r *http.Request, who P, action Action, res Resource) (err error) {
	defer func() {
		if p := recover(); p != nil {
			h.cfg.log.Error("admin: Authorize panicked", "action", string(action), "panic", fmt.Sprint(p))
			err = errors.New("admin: Authorize panicked")
		}
	}()
	return h.auth.Authorize(r.Context(), Request[P]{Who: who, Action: action, Resource: res, HTTP: r})
}

// may asks Authorize about a second action of the same call, one that only
// decides what the answer shows: a refusal is not written or audited.
func (h *handler[P]) may(r *http.Request, action Action, res Resource) bool {
	c, _ := r.Context().Value(callKey[P]{}).(*call[P])
	if c == nil {
		return false
	}
	return h.ask(r, c.who, action, res) == nil
}

// by is the caller's name for a version log.
func (h *handler[P]) by(r *http.Request) string {
	c, _ := r.Context().Value(callKey[P]{}).(*call[P])
	if c == nil || h.auth.Name == nil {
		return "admin"
	}
	return h.auth.Name(c.who)
}

// fail answers an operation's error. Errors the library names are sent with
// their message, which names runs, flows, calls and abilities: one that
// names, in the run id form, a run the caller may not see (another run
// than the one the request names) is replaced by hiddenError, with its
// code kept. Anything else is logged and answered with a bare 500, so a
// backend's text never reaches the client.
func (h *handler[P]) fail(w http.ResponseWriter, r *http.Request, err error) {
	h.failWith(w, r, err, nil)
}

// failWith is fail with extra fields in the error body (a bulk action's
// counts so far).
func (h *handler[P]) failWith(w http.ResponseWriter, r *http.Request, err error, extra *Bulk) {
	if c, _ := r.Context().Value(callKey[P]{}).(*call[P]); c != nil {
		c.err = err.Error()
	}
	status, code := classify(err)
	msg := "internal error"
	if status == http.StatusInternalServerError {
		h.cfg.log.Error("admin: operation failed", "path", r.URL.Path, "err", err)
	} else {
		msg = err.Error()
		if h.links(r, workflow.RunID(r.PathValue("id"))).names(msg) {
			msg = hiddenError
		}
	}
	var e apiError
	e.Error.Code, e.Error.Message, e.Bulk = code, msg, extra
	var fe *journal.ForwardError
	if status != http.StatusInternalServerError && errors.As(err, &fe) {
		f := h.links(r, workflow.RunID(r.PathValue("id"))).forward(fe)
		if e.Error.Forward = &f; f.Hidden > 0 {
			e.Error.Message = hiddenForward
		}
	}
	writeJSON(w, status, e)
}

// notFound answers a run that does not exist or that the caller may not
// see, alike; why goes to the audit only.
func (h *handler[P]) notFound(w http.ResponseWriter, r *http.Request, action Action, res Resource, why string) {
	if c, _ := r.Context().Value(callKey[P]{}).(*call[P]); c != nil {
		c.action, c.res, c.err = action, res, why
	}
	writeError(w, http.StatusNotFound, CodeNotFound, notFoundMessage)
}

// allowed records, for the audit, an action Authorize allowed through may.
func (h *handler[P]) allowed(r *http.Request, action Action, res Resource) {
	if c, _ := r.Context().Value(callKey[P]{}).(*call[P]); c != nil {
		c.action, c.res, c.allowed = action, res, true
	}
}

// badRequest answers a request the handler could not read.
func badRequest(w http.ResponseWriter, msg string) {
	writeError(w, http.StatusBadRequest, CodeInvalid, msg)
}

// writeJSON answers v as JSON.
func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		status, b = http.StatusInternalServerError, []byte(`{"error":{"code":"internal","message":"internal error"}}`)
	}
	hd := w.Header()
	hd.Set("Content-Type", "application/json")
	hd.Set("Cache-Control", "no-store")
	hd.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}

// apiError is the error body. Bulk is a bulk action's counts up to the
// error that stopped it.
type apiError struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		// Forward is set when a run that gave something back was to go back
		// over it.
		Forward *Forward `json:"forward,omitempty"`
	} `json:"error"`
	Bulk *Bulk `json:"bulk,omitempty"`
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	var e apiError
	e.Error.Code, e.Error.Message = code, msg
	writeJSON(w, status, e)
}

// readJSON decodes a write's body into v; an empty body leaves v as it is.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	switch {
	case errors.Is(err, io.EOF):
		return true // no body: the route's zero options
	case err == nil:
		// One JSON value and nothing after it but space: "{} junk" or two
		// values are refused, not read as the first.
		more := dec.Decode(&json.RawMessage{})
		if errors.Is(more, io.EOF) {
			return true
		}
		err = errors.New("more data after the JSON value")
		var tooBig *http.MaxBytesError
		if errors.As(more, &tooBig) {
			err = more
		}
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		writeError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "the body is too large")
		return false
	}
	badRequest(w, "the body is not the JSON this route takes: "+err.Error())
	return false
}
