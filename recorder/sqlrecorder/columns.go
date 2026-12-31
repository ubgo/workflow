package sqlrecorder

import (
	"database/sql"
	"encoding/json"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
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

const runCols = "id, flow, rkey, version, instance, generation, attempt, labels, source, status, err_msg, err_code, " +
	"output, output_size, output_codec, input, input_size, input_codec, created, ended, seen, copied, synced, trimmed"

const callCols = "run_id, instance, attempt, ckey, cid, kind, action, status, child, tries, snoozes, output, output_size, " +
	"output_codec, err_msg, err_code, started, ended, seq, seen, unknown_outcome, unsure"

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
	return []any{string(r.ID), r.Flow, clean(r.Key), r.Version, r.Instance, r.Generation, r.Attempt, labels, r.Source, string(r.Status),
		msg, code, r.Output, r.OutputSize, clean(r.OutputCodec), r.Input, r.InputSize, clean(r.InputCodec), nanos(r.Created), nanos(r.Ended),
		nanos(r.At), nanos(r.Copied), clean(r.Synced), boolInt(r.Trimmed)}, nil
}

func callArgs(c recorder.Call) []any {
	msg, code := errArgs(c.Err)
	return []any{string(c.Run), c.Instance, c.Attempt, c.Key, clean(c.ID), string(c.Kind), clean(c.Action), string(c.Status), clean(c.Child),
		c.Tries, c.Snoozes, c.Output, c.OutputSize, clean(c.OutputCodec), msg, code, nanos(c.Started), nanos(c.Ended), c.Seq, nanos(c.At),
		boolInt(c.Unknown), boolInt(c.Unsure)}
}

func errArgs(e *recorder.Error) (sql.NullString, sql.NullString) {
	if e == nil {
		return sql.NullString{}, sql.NullString{}
	}
	return sql.NullString{String: clean(e.Msg), Valid: true}, sql.NullString{String: clean(e.Code), Valid: true}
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

func scanRun(sc scanner) (recorder.Run, error) {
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
	r.Created, r.Ended, r.At, r.Trimmed = fromNanos(created), fromNanos(ended), fromNanos(seen), trimmed != 0
	r.Copied = fromNanos(copied)
	r.Output, r.Input = nilIfEmpty(r.Output), nilIfEmpty(r.Input)
	return r, nil
}

func scanCall(sc scanner) (recorder.Call, error) {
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
