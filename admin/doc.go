// Package admin is the operator surface of one workflow engine, for Go code,
// a JSON API and a web UI.
//
// An Admin wraps an *engine.Engine and reads and changes runs through the
// engine's operator calls: Get, Query, Cancel, CancelMatching, Resume, Reset
// and its preview PlanReset, Move, Send, pauses, schedules, nodes, versions
// and Prune. An operation the backend has no ability for is refused with an
// *UnsupportedError that names the ability (it matches
// workflow.ErrUnsupported); Features lists what this engine can do.
//
// A run that stopped as changed (its code no longer makes the calls its
// history saved) carries its error and an Advice: what an operator can do
// about it, in order.
//
// NewHandler serves the JSON API and the UI under any mount point: mount it
// with http.StripPrefix on the prefix without its trailing slash, for both
// the prefix and the prefix with a slash (mux.Handle("/admin/",
// http.StripPrefix("/admin", h)), and the same for "/admin"); GET of the
// prefix leads to the UI under it. It is closed by default: while Auth.Identify or Auth.Authorize is nil every path
// answers 403. Writes need Content-Type: application/json. Payloads (inputs,
// outputs, signal values) are left out unless the Admin was made with
// WithPayloads, and run labels unless it was made with WithLabels. A run's
// saved error text is always shown: it is what an operator acts on, and a
// changed run's error is the account of the change the operator must see
// to act on it; an application should keep secrets out of the errors it
// returns. An error the API does not know is logged and answered with a
// bare "internal error", so a backend's text never reaches a browser.
//
// Runs a caller may not see (ActionShowRun on that run) follow one rule.
// Authorizing a run authorizes everything recorded in its own history,
// including what its calls returned: a child's outcome, error, input and
// output as the parent saved them, its past records, events and delivery
// ids are shown as recorded. The child's own page and records follow the
// child's authorization, and so do the views that link to a run by id: the
// Children list, an Advice step that points at a child, a child's Parent,
// ChangedBy, a schedule's LastRun and list rows (a hidden run is left out,
// its id field is blank). If a parent and child need different visibility,
// the app must not show the parent to people who may not see the child's
// result.
//
// A run the caller may not see and a run that does not exist get the same
// 404, on reads and on writes (a write needs ActionShowRun on the run as
// well as its own action; a caller who may see the run but not act on it
// gets 403). A run whose row names no flow is treated as not found, so a
// rule that scopes by flow fails closed. Whether a caller may see a run is
// one check, built from the engine's row (id, flow, labels), whether or not
// WithLabels shows labels: single reads, lists, bulk actions (dry or real:
// a bulk action counts and acts only on runs the caller may see), links,
// and the answers of a change or a schedule trigger all use it.
//
// The promise is narrow: admin never reveals a hidden run's id, input,
// output or error, except inside a visible run's own saved history: a
// changed run's own error text may name a hidden child's id and error,
// because that text is the visible run's record. That more rows exist than
// the caller sees is not covered: a list reads at most MaxScan rows a page,
// so a page may be short, or empty with a next. Every next is the last row
// read sealed with AES-GCM under WithCursorKey, shown row or hidden, and
// after accepts only such a cursor: a plain run id is refused like a cursor
// this server did not make (400), so nobody can probe where hidden runs are
// by guessing ids. A valid cursor may be sent again; it names only a
// position its holder was already given. NewHandler requires the key with
// an Authorize (at least MinCursorKey secret bytes; there is no random
// default, so replicas behind one address share the key you give them). An
// operation's error that names a run the caller may not see, in the run id
// form ("r_" and exactly 32 lowercase hex digits, wherever it appears), is
// answered with a neutral message and its code.
//
// The HTTP prune (with a dry form) is checked and all or nothing: the
// engine prunes by time only, so the handler first reads the runs it may
// remove (done or cancelled, ended before the time: backend.RunQuery's
// EndedBefore, so later runs are never read) and refuses with 403, naming
// none, when one is a run the caller may not see. It answers 409 when more
// than the bound (WithPruneBound) ended before the time: an earlier time
// always gets under it. A run with no end time is never a candidate, and
// the engine never prunes one; a row the query returns outside EndedBefore
// fails the prune closed. The time must be at least PruneMargin before the
// backend's clock, so a run that ends after the check is not pruned with
// them. Admin.Prune, for code in the process, is not scoped.
//
// A pause names one of a queue, a flow or the default queue
// ({"default":true}, the engine's PauseTarget{}); an empty body pauses
// nothing.
//
// Schedules, queue depths, version counts and health are not scoped by run
// visibility, by design: they name flows and counts, never a run.
//
// The UI is one page, one style sheet and one script, embedded and written
// for this package, served under a strict Content-Security-Policy.
package admin
