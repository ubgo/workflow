package memory

import (
	"context"

	"github.com/ubgo/workflow"
)

var _ workflow.ClaimHolder = (*Client)(nil)

// WithClaimsHeld builds a client that runs no step until ResumeClaims
// (workflow.ClaimHolder); everything else starts as usual.
//
//ds:def id=memory-withclaimsheld-w7j2vq6x owner=@khanakia stability=stable
func WithClaimsHeld() Option { return func(m *Client) { m.claimsHeld = true } }

// HoldClaims stops this client's workers taking steps
// (workflow.ClaimHolder). An attempt taken before it, one waiting for its
// worker slots (Step.Slots) included, runs to its end.
//
//ds:def id=memory-client-holdclaims-m3f8kt9z owner=@khanakia stability=stable
func (c *Client) HoldClaims(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.claimsHeld = true
	return nil
}

// ResumeClaims lets the workers take steps again.
//
//ds:def id=memory-client-resumeclaims-b9d4xr7n owner=@khanakia stability=stable
func (c *Client) ResumeClaims(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.claimsHeld = false
	c.taskCond.Broadcast()
	return nil
}

// ClaimsHeld reports whether this client's claims are held.
func (c *Client) ClaimsHeld() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.claimsHeld
}
