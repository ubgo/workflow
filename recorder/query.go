package recorder

import (
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// Page sizes of Runs.
const (
	DefaultLimit = 50
	MaxLimit     = 1000
)

// Query selects runs of the history.
type Query struct {
	Flow     string               // of this flow; "": every flow
	Statuses []workflow.RunStatus // any of them; empty: every status
	Labels   map[string]string    // every one must match
	Source   string               // started by it (Run.Source); "": any
	From, To time.Time            // Created in [From, To); zero: open
	Cursor   string               // Page.Next of the page before; "": the first page
	Limit    int                  // 0: DefaultLimit
}

// Page is one page of Runs.
type Page struct {
	Runs []Run  // without their calls
	Next string // "": the last page
}

// Check refuses a query a store cannot answer, and returns its limit.
func (q Query) Check() (int, error) {
	switch {
	case q.Limit < 0 || q.Limit > MaxLimit:
		return 0, fmt.Errorf("%w: recorder: limit %d is not in 0..%d", workflow.ErrMisuse, q.Limit, MaxLimit)
	case !q.From.IsZero() && !q.To.IsZero() && !q.From.Before(q.To):
		return 0, fmt.Errorf("%w: recorder: From must be before To", workflow.ErrMisuse)
	}
	if _, _, err := DecodeCursor(q.Cursor); err != nil {
		return 0, err
	}
	if q.Limit == 0 {
		return DefaultLimit, nil
	}
	return q.Limit, nil
}

// Matches reports whether r passes the query's filters (not its cursor).
func (q Query) Matches(r Run) bool {
	if q.Flow != "" && r.Flow != q.Flow || q.Source != "" && r.Source != q.Source {
		return false
	}
	if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, r.Status) {
		return false
	}
	for k, v := range q.Labels {
		if got, ok := r.Labels[k]; !ok || got != v {
			return false
		}
	}
	if !q.From.IsZero() && r.Created.Before(q.From) || !q.To.IsZero() && !r.Created.Before(q.To) {
		return false
	}
	return true
}

// After reports whether r comes after the cursor's run in the order of Runs.
func After(r Run, created time.Time, id workflow.RunID) bool {
	if !r.Created.Equal(created) {
		return r.Created.Before(created)
	}
	return r.ID < id
}

// EncodeCursor is the cursor that starts after the run.
func EncodeCursor(r Run) string {
	at, _ := r.Created.UTC().MarshalText() // never fails for a time a store kept
	return base64.RawURLEncoding.EncodeToString(append(append(at, '|'), r.ID...))
}

// DecodeCursor reads a cursor; "" decodes to the zero values.
func DecodeCursor(c string) (created time.Time, id workflow.RunID, err error) {
	if c == "" {
		return time.Time{}, "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(c)
	if err == nil {
		at, rid, found := strings.Cut(string(raw), "|")
		if perr := created.UnmarshalText([]byte(at)); found && perr == nil && rid != "" {
			return created, workflow.RunID(rid), nil
		}
	}
	return time.Time{}, "", fmt.Errorf("%w: recorder: bad cursor", workflow.ErrMisuse)
}
