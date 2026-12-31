package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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
		if h.links(r, workflow.RunID(r.PathValue("id"))).mentionsHidden(msg) {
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

// classify maps an operation's error to an HTTP status and an API code. An
// error the library does not name is internal.
func classify(err error) (int, string) {
	switch {
	case errors.Is(err, workflow.ErrUnsupported):
		return http.StatusNotImplemented, CodeUnsupported
	case errors.Is(err, workflow.ErrNotFound):
		return http.StatusNotFound, CodeNotFound
	case errors.Is(err, workflow.ErrMisuse), errors.Is(err, workflow.ErrUnknownSignal), errors.Is(err, workflow.ErrDecode),
		errors.Is(err, workflow.ErrSecret):
		return http.StatusBadRequest, CodeInvalid
	case errors.Is(err, workflow.ErrRunEnded), errors.Is(err, workflow.ErrExists), errors.Is(err, workflow.ErrSkipped),
		errors.Is(err, journal.ErrLeaseLost), errors.Is(err, journal.ErrUnsettled),
		errors.Is(err, engine.ErrWouldStrand), errors.Is(err, engine.ErrMovedOn), errors.Is(err, errPruneTooMany):
		return http.StatusConflict, CodeConflict
	}
	return http.StatusInternalServerError, CodeInternal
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

// lateMessage answers a read whose time was over.
const lateMessage = "the read took longer than it may: the store is slow or away"

// readAnswer writes the answer of a read, unless the read's time is over by
// then. Many reads make up a page, and some of them take an error for a no: a
// run that cannot be read is not shown, an Authorize that fails refuses. Once
// the time is over all of them fail, and the page would say what is not so (no
// runs, a run you may not see), so an error goes out in its place, whatever
// the route wanted to answer.
type readAnswer struct {
	http.ResponseWriter
	ctx   context.Context
	late  func() // told once when the time was over; not when the client has left
	begun bool
	drop  bool // the route's body does not go out
}

func (a *readAnswer) WriteHeader(status int) {
	if a.begun {
		return
	}
	a.begun = true
	err := a.ctx.Err()
	if end, ok := a.ctx.Deadline(); ok && err == nil && !time.Now().Before(end) {
		err = context.DeadlineExceeded // its timer comes a little late, and a connection with the same deadline has failed by then
	}
	if err == nil {
		a.ResponseWriter.WriteHeader(status)
		return
	}
	a.drop = true
	if errors.Is(err, context.DeadlineExceeded) {
		a.late()
	}
	for _, k := range []string{"Location", "Content-Length", "ETag"} {
		a.Header().Del(k)
	}
	writeError(a.ResponseWriter, http.StatusGatewayTimeout, CodeTimeout, lateMessage)
}

func (a *readAnswer) Write(b []byte) (int, error) {
	a.WriteHeader(http.StatusOK)
	if a.drop {
		return len(b), nil
	}
	return a.ResponseWriter.Write(b)
}
