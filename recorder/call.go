package recorder

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// call is a saved record as a call write, its bodies redacted and bounded.
func (o *options) call(run workflow.RunID, flow, instance string, rec journal.Record, at time.Time) Call {
	c := Call{Run: run, Instance: instance, Attempt: rec.Attempt, Key: rec.Key, ID: rec.ID, Kind: rec.Kind, Action: rec.Action,
		Status: rec.Status, Child: rec.Child, Tries: rec.Tries, Snoozes: rec.Snoozes, OutputCodec: rec.OutputCodec(),
		Started: rec.Started, Ended: rec.Ended, Seq: rec.Seq, At: at}
	info := PayloadInfo{Kind: PayloadCall, Flow: flow, Call: rec.ID, Codec: c.OutputCodec}
	max := o.outputs
	if rec.Kind == journal.KindEvent {
		info.Kind, max = PayloadEvent, o.events
	}
	c.Output, c.OutputSize = o.body(info, rec.Output, max)
	if rec.Err != nil {
		c.Err = o.errText(flow, rec.ID, rec.Err.Msg, rec.Err.Code)
	}
	return c
}
