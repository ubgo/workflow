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
// The UI is one page, one style sheet and one script, embedded and written
// for this package, served under a strict Content-Security-Policy.
package admin
