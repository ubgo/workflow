package admin

import (
	"context"
	"net/http"
	"time"
)

// AuditEntry is one write action as the audit sees it.
type AuditEntry struct {
	At       time.Time // when the write was answered, by WithClock
	Who      any       // the principal Identify returned; nil when there is none
	Method   string    // the HTTP method
	Path     string    // the path below the mount
	Action   Action    // "" when the write was refused before its action was known
	Resource Resource  // what the action was about
	Allowed  bool      // Authorize said yes; the operation may have failed all the same (Err)
	Status   int       // the HTTP status answered
	Err      string    // the operation's error, unredacted: the audit is the server's
}

// AuditSink receives audit entries. It must not block for long.
type AuditSink func(ctx context.Context, e AuditEntry)

// audit sends one write to the audit sink, if there is one.
func (h *handler[P]) audit(r *http.Request, c *call[P], status int) {
	if h.cfg.audit == nil {
		return
	}
	var who any
	if c.identified {
		who = c.who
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
