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
// values. Without it they are left out of every answer.
func WithPayloads() Option { return func(o *options) { o.payloads = true } }

// WithLabels shows run labels. Without it they are left out of every
// answer; a label filter still works, since the caller names the label.
func WithLabels() Option { return func(o *options) { o.labels = true } }

// QueueScan bounds how many live runs Queues reads to count the queues; 0:
// 10,000. A count that reached the bound says so (Queue.Truncated).
func QueueScan(n int) Option { return func(o *options) { o.queueScan = n } }

// NodesWithin is how recent a node's heartbeat must be for Nodes to list it;
// 0: one minute.
func NodesWithin(d time.Duration) Option { return func(o *options) { o.nodesWithin = d } }

// New makes the operator surface of an engine.
func New(eng *engine.Engine, opts ...Option) *Admin {
	o := options{queueScan: 10000, nodesWithin: time.Minute}
	for _, op := range opts {
		op(&o)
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
