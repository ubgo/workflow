package sqlrecorder

import (
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/internal/storable"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// Times are kept as Unix nanoseconds, 0 for the zero time, so every dialect
// orders and compares them the same way.
func nanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// columns are a table's columns in the order that its arguments and its scan
// keep: the keys first, which name a row, then the rest.
type columns struct {
	names []string
	keys  int
}

// A new column goes into its table (ddls), into the list here, and at the
// same place into the arguments and the scan below.
var (
	// runColumns go with runArgs and scanRun.
	runColumns = columns{keys: 1, names: []string{"id",
		"flow", "rkey", "version", "instance", "generation", "attempt", "labels", "source", "status", "err_msg", "err_code",
		"output", "output_size", "output_codec", "input", "input_size", "input_codec", "created", "ended", "seen", "copied", "synced", "trimmed"}}

	// callColumns go with callArgs and scanCall.
	callColumns = columns{keys: 4, names: []string{"run_id", "instance", "attempt", "ckey",
		"cid", "kind", "action", "status", "child", "tries", "snoozes", "output", "output_size",
		"output_codec", "err_msg", "err_code", "started", "ended", "seq", "seen", "unknown_outcome", "unsure"}}
)

// list is every column, as a SELECT names them.
func (c columns) list() string { return strings.Join(c.names, ", ") }

// insert writes a new row; its arguments are in the order of the columns.
func (c columns) insert(table string) string {
	return "INSERT INTO " + table + " (" + c.list() + ") VALUES (" + marks(len(c.names)) + ")"
}

// update writes every column of a row but its keys, by its keys. args are in
// the order of the columns, and come back in the order of the statement.
func (c columns) update(table string, args []any) (string, []any) {
	return "UPDATE " + table + " SET " + equal(c.names[c.keys:], ", ") + " WHERE " + c.byKeys(),
		slices.Concat(args[c.keys:], args[:c.keys])
}

// byKeys is the condition that finds one row.
func (c columns) byKeys() string { return equal(c.names[:c.keys], " AND ") }

// equal is "a = ?" for each name.
func equal(names []string, between string) string {
	return strings.Join(names, " = ?"+between) + " = ?"
}

// runArgs is a run as the values of runColumns.
func runArgs(r recorder.Run) ([]any, error) {
	var labels sql.NullString
	if r.Labels != nil {
		b, err := json.Marshal(r.Labels)
		if err != nil {
			return nil, err
		}
		labels = sql.NullString{String: string(b), Valid: true}
	}
	msg, code := errArgs(r.Err)
	return []any{string(r.ID), r.Flow, storable.Text(r.Key), r.Version, r.Instance, r.Generation, r.Attempt, labels, r.Source, string(r.Status),
		msg, code, r.Output, r.OutputSize, storable.Text(r.OutputCodec), r.Input, r.InputSize, storable.Text(r.InputCodec), nanos(r.Created), nanos(r.Ended),
		nanos(r.At), nanos(r.Copied), storable.Text(r.Synced), boolInt(r.Trimmed)}, nil
}

// callArgs is a call as the values of callColumns.
func callArgs(c recorder.Call) []any {
	msg, code := errArgs(c.Err)
	return []any{string(c.Run), c.Instance, c.Attempt, c.Key, storable.Text(c.ID), string(c.Kind),
		storable.Text(c.Action), string(c.Status), storable.Text(c.Child), c.Tries, c.Snoozes, c.Output, c.OutputSize, storable.Text(c.OutputCodec), msg, code,
		nanos(c.Started), nanos(c.Ended), c.Seq, nanos(c.At), boolInt(c.Unknown), boolInt(c.Unsure)}
}

func errArgs(e *recorder.Error) (sql.NullString, sql.NullString) {
	if e == nil {
		return sql.NullString{}, sql.NullString{}
	}
	return sql.NullString{String: storable.Text(e.Msg), Valid: true}, sql.NullString{String: storable.Text(e.Code), Valid: true}
}

func errOf(msg, code sql.NullString) *recorder.Error {
	if !msg.Valid {
		return nil
	}
	return &recorder.Error{Msg: msg.String, Code: code.String}
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// scanRun reads the values of runColumns.
func scanRun(sc dbconn.Scanner) (recorder.Run, error) {
	var r recorder.Run
	var id, status string
	var labels, msg, code sql.NullString
	var created, ended, seen, copied, trimmed int64
	err := sc.Scan(&id, &r.Flow, &r.Key, &r.Version, &r.Instance, &r.Generation, &r.Attempt, &labels, &r.Source, &status, &msg, &code,
		&r.Output, &r.OutputSize, &r.OutputCodec, &r.Input, &r.InputSize, &r.InputCodec, &created, &ended, &seen, &copied, &r.Synced, &trimmed)
	if err != nil {
		return r, err
	}
	if labels.Valid {
		if err := json.Unmarshal([]byte(labels.String), &r.Labels); err != nil {
			return r, err
		}
	}
	r.ID, r.Status, r.Err = workflow.RunID(id), workflow.RunStatus(status), errOf(msg, code)
	r.Created, r.Ended, r.At, r.Trimmed = fromNanos(created), fromNanos(ended), fromNanos(seen), trimmed&1 != 0 // see marked
	r.Copied = fromNanos(copied)
	r.Output, r.Input = nilIfEmpty(r.Output), nilIfEmpty(r.Input)
	return r, nil
}

// scanCall reads the values of callColumns.
func scanCall(sc dbconn.Scanner) (recorder.Call, error) {
	var c recorder.Call
	var run, kind, status string
	var msg, code sql.NullString
	var started, ended, seen, unknown, unsure int64
	err := sc.Scan(&run, &c.Instance, &c.Attempt, &c.Key, &c.ID, &kind, &c.Action, &status, &c.Child, &c.Tries, &c.Snoozes, &c.Output,
		&c.OutputSize, &c.OutputCodec, &msg, &code, &started, &ended, &c.Seq, &seen, &unknown, &unsure)
	if err != nil {
		return c, err
	}
	c.Run, c.Kind, c.Status, c.Err = workflow.RunID(run), journal.Kind(kind), journal.Status(status), errOf(msg, code)
	c.Started, c.Ended, c.At = fromNanos(started), fromNanos(ended), fromNanos(seen)
	c.Unknown, c.Unsure = unknown != 0, unsure != 0
	c.Output = nilIfEmpty(c.Output)
	return c, nil
}

// nilIfEmpty keeps "not kept" as nil: a store hands back no empty body.
func nilIfEmpty(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}
