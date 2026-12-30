package sqlstore

import (
	"context"

	"github.com/ubgo/workflow"
)

var _ workflow.ClaimHolder = (*Client)(nil)

// WithClaimsHeld builds a client that claims nothing until ResumeClaims
// (workflow.ClaimHolder), so a process decides whether it may take work
// before it takes any. Everything else starts as usual. A client that
// never claims (WithEnqueueOnly, WithSchedulerOnly) reports the hold and
// is otherwise unchanged.
//
//ds:def id=sql-withclaimsheld-t4k9mz2r owner=@khanakia stability=stable
func WithClaimsHeld() Option { return func(cl *Client) { cl.claimsHeld = true } }

// HoldClaims stops this client claiming steps (workflow.ClaimHolder). It
// waits for the claim transactions already under way, so what this client
// runs afterwards is only what it had claimed by the time it returns.
// Steps whose lease expired are not reclaimed by a held client either.
// Other clients of the same tables are not affected.
//
//ds:def id=sql-client-holdclaims-p6xw8d3v owner=@khanakia stability=stable
func (c *Client) HoldClaims(ctx context.Context) error {
	c.mu.Lock()
	c.claimsHeld = true
	var wait chan struct{}
	if c.claiming > 0 {
		if c.claimsIdle == nil {
			c.claimsIdle = make(chan struct{})
		}
		wait = c.claimsIdle
	}
	c.mu.Unlock()
	if wait == nil {
		return nil
	}
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ResumeClaims lets this client claim again and wakes its workers.
//
//ds:def id=sql-client-resumeclaims-c5rn7y4b owner=@khanakia stability=stable
func (c *Client) ResumeClaims(context.Context) error {
	c.mu.Lock()
	was := c.claimsHeld
	c.claimsHeld = false
	c.mu.Unlock()
	if was {
		c.wakeWorkers()
	}
	return nil
}

// ClaimsHeld reports whether this client's claims are held.
func (c *Client) ClaimsHeld() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.claimsHeld
}

// beginClaim and endClaim bracket one claim transaction. The check and the
// count share c.mu with HoldClaims, so no claim starts after HoldClaims
// read the count.
func (c *Client) beginClaim() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.claimsHeld {
		return false
	}
	c.claiming++
	return true
}

func (c *Client) endClaim() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.claiming--
	if c.claiming == 0 && c.claimsIdle != nil {
		close(c.claimsIdle)
		c.claimsIdle = nil
	}
}
