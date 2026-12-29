package recorder

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// libraryMark starts the name of every signal, and the key of every page
// line, that the library writes itself: "~end/", "~group/", "~ended/",
// "~page#". An author's id or signal name cannot hold it.
const libraryMark = "~"

// call is a saved record as a call write, its bodies redacted and bounded.
// Every record the history keeps comes through here, a notice's and a copy's
// alike.
func (o *options) call(run workflow.RunID, flow, instance string, rec journal.Record, at time.Time) Call {
	if rec.Kind == journal.KindSignal {
		// a kept signal is the run's, not a generation's: ContinueAsNew
		// moves it along with its key (design 4.18), so it is one row
		instance = ""
	}
	c := Call{Run: run, Instance: instance, Attempt: rec.Attempt, Key: rec.Key, ID: rec.ID, Kind: rec.Kind, Action: rec.Action,
		Status: rec.Status, Child: rec.Child, Tries: rec.Tries, Snoozes: rec.Snoozes, OutputCodec: rec.OutputCodec(),
		Started: rec.Started, Ended: rec.Ended, Seq: rec.Seq, At: at}
	if !rec.ReadOnly && !rec.NoEffect {
		c.Unknown, c.Unsure = rec.Status == journal.StatusFailed && rec.Unknown(), rec.Unsure
	}
	info := PayloadInfo{Kind: PayloadCall, Flow: flow, Call: rec.ID, Codec: c.OutputCodec}
	max, out := o.outputs, rec.Output
	switch {
	case libraryBody(rec):
		max = 0 // never kept, whatever the options
	case rec.Kind == journal.KindEvent:
		info.Kind, max = PayloadEvent, o.events
		if max > 0 && strings.HasPrefix(rec.Key, libraryMark) {
			out = o.pageLine(flow, rec)
		}
	}
	c.Output, _ = o.body(info, out, max)
	c.OutputSize = len(rec.Output)
	if rec.Err != nil {
		c.Err = o.errText(flow, rec.ID, rec.Err.Msg, rec.Err.Code)
	}
	return c
}

// libraryBody reports whether a record's output is the payload of a signal
// the library sent on its own behalf: the end of a child or of a group. It
// is an envelope that holds other runs' outputs, in base64, and their errors,
// where no Redactor would find them. The signal's own record holds it, and so
// does the record of the wait or select that took it. A Call takes one too,
// but saves the output it opened, which is a call's result like any other.
func libraryBody(rec journal.Record) bool {
	switch rec.Kind {
	case journal.KindSignal:
		return strings.HasPrefix(rec.ID, libraryMark) || strings.HasPrefix(journal.SignalName(rec.Key), libraryMark)
	case journal.KindCall:
		return false
	}
	return rec.Took != "" && strings.HasPrefix(journal.SignalName(rec.Took), libraryMark)
}

// pageLine is a line the library wrote on the run's page, its message
// scrubbed as an error: it may quote the error of a child that stopped. One
// that cannot be read is not kept.
func (o *options) pageLine(flow string, rec journal.Record) []byte {
	var line journal.EventLine
	if err := json.Unmarshal(rec.Output, &line); err != nil {
		return nil
	}
	line.Msg = o.errText(flow, rec.ID, line.Msg, "").Msg
	b, err := json.Marshal(line)
	if err != nil {
		return nil
	}
	return b
}
