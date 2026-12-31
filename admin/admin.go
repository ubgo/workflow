package admin

import (
	"time"

	"github.com/ubgo/workflow/engine"
)

// Admin is the operator surface of one engine.
type Admin struct {
	eng *engine.Engine
	opt options
}

type options struct {
	payloads    bool
	labels      bool
	queueScan   int
	nodesWithin time.Duration
}

// Option is an option of New.
type Option func(*options)

// WithPayloads shows run inputs, outputs, call inputs and outputs and signal
// values, and what a run said with Progress. Without it they are left out of every
// answer. They are shown as they are saved: of a value that an encrypting codec wrote
// only the size.
func WithPayloads() Option { return func(o *options) { o.payloads = true } }

// WithLabels shows run labels. Without it they are left out of every
// answer; a label filter still works, since the caller names the label.
func WithLabels() Option { return func(o *options) { o.labels = true } }

// WithQueueScan bounds how many live runs Queues reads to count the queues; 0:
// 10,000. A count that reached the bound says so (QueueStats.Truncated).
func WithQueueScan(n int) Option { return func(o *options) { o.queueScan = n } }

// WithNodesWithin is how far back Nodes looks for a worker's last sign of life (1
// minute by default). A worker writes one at most once per quarter of its
// engine.LiveWithin, so with a LiveWithin over 4 minutes set this to the same
// time, or a healthy worker drops out of the list. One that crashed stays
// listed until its last sign is older than this.
func WithNodesWithin(d time.Duration) Option { return func(o *options) { o.nodesWithin = d } }

// New makes the operator surface of an engine.
func New(eng *engine.Engine, opts ...Option) *Admin {
	o := options{queueScan: 10000, nodesWithin: time.Minute}
	for _, op := range opts {
		if op != nil {
			op(&o)
		}
	}
	if o.queueScan <= 0 {
		o.queueScan = 10000
	}
	if o.nodesWithin <= 0 {
		o.nodesWithin = time.Minute
	}
	return &Admin{eng: eng, opt: o}
}

// Engine is the engine this Admin works on.
func (a *Admin) Engine() *engine.Engine { return a.eng }
