// Package update is a request with a reply into a running flow ("add this
// item to the open cart and tell me the new total"), built only on the
// contract: Send, Wait or Select, Run, and a host that exports a run's
// history. It adds nothing to the journal.
//
// The caller's Ask sends a Request with a fresh id. The flow takes it with
// Wait or Select and answers it with Reply, a Run whose id is
// "reply-<request id>", so the answer is that call's saved result, written
// once whatever later passes do. Ask reads the run's history until the reply
// is there in the run's current attempt, the run ends, or ctx ends.
package update

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Request carries the caller's question and the id its reply is saved under.
type Request[Q any] struct {
	ID   string `json:"id"`
	Body Q      `json:"body"`
}

// Asker is a host whose runs' histories can be read: history.Of(eng), of
// package engine/history. It is frozen; a new ability is an optional
// interface beside it.
type Asker interface {
	workflow.Host
	// Export reads the run's current generation: its current attempt's
	// records, and its old attempts in Past.
	Export(ctx context.Context, ref workflow.RunRef) (journal.View, error)
}

// allExporter is the optional ability to read every kept generation of a
// run, which history.Of(eng) has: how Ask follows a run that continued as new
// after it sent the request. It returns one View per generation, newest
// first; an ended generation's View holds that generation's final attempt in
// Records (its older attempts in Past), the current one is what Export
// returns.
type allExporter interface {
	ExportAll(ctx context.Context, ref workflow.RunRef) ([]journal.View, error)
}

// ErrNoReply: the run stopped (ended, failed or changed), started again, or
// moved on where Ask cannot follow it, without answering the request; or a
// reset sent its reply to history. In that last case the run may still take
// the request again and reply anew, so a caller that asks again may have it
// acted on twice.
var ErrNoReply = errors.New("update: the run ended without a reply")

// ErrReplyFailed: the flow answered the request with an error. Its message
// is the saved error's.
var ErrReplyFailed = errors.New("update: the reply failed")

// AskOption is an option of Ask. It is sealed.
type AskOption interface{ askOpt(*askSettings) }

type askSettings struct{ poll time.Duration }

func settingsOf(opts []AskOption) askSettings {
	set := askSettings{poll: DefaultPoll}
	for _, o := range opts {
		if o != nil {
			o.askOpt(&set)
		}
	}
	if set.poll <= 0 {
		set.poll = DefaultPoll
	}
	return set
}

type pollOption time.Duration

func (p pollOption) askOpt(s *askSettings) { s.poll = time.Duration(p) }

// DefaultPoll is how often Ask reads the run's history without Poll.
const DefaultPoll = 10 * time.Millisecond

// Poll is how often Ask reads the run's history. The interval is the
// caller's, never a package variable two callers would fight over.
func Poll(d time.Duration) AskOption { return pollOption(d) }

// replyID is the id of the Run that answers the request.
func replyID(request string) string { return "reply-" + request }

// Ask sends q to the run and waits for its reply. With an engine, h is
// history.Of(eng), of package engine/history. A reply that fails is
// returned as an error; a run that ends without one, ErrNoReply. A run seen
// stopped before the send gets no request: Ask returns ErrNoReply at once. A
// run that stops after that look (even before the send lands) keeps the
// request, so a later reset or resume may still act on it. Replies are read
// as JSON: on a host whose codec seals payloads (codec.Encrypted), a reply is
// an ErrDecode error, though the run already acted on the request, so asking
// again acts on it twice. Inside a call, a try that runs again asks the same
// request and gets its reply, in whichever generation answered it; see
// requestID. Inside a call, a run past its first generation on a host that
// cannot read ended generations gets ErrNoReply without a send. A try that
// runs again only after retention pruned the generation that answered cannot
// find that reply: its request is dropped as already delivered, and it waits
// until ctx ends, so give such a call a Timeout.
func Ask[Q, A any](ctx context.Context, h Asker, to workflow.RunRef, sig workflow.Signal[Request[Q]], q Q, opts ...AskOption) (A, error) {
	var zero A
	id, send, err := requestID(ctx, to, sig.Name(), q)
	if err != nil {
		return zero, err
	}
	before, err := h.Export(ctx, to)
	if err != nil {
		return zero, err
	}
	request := pendingRequest[A]{h: h, to: to, reply: replyID(id), maybeSent: len(send) > 0, sentIn: before.Generation}
	if a, found, err := request.findEarlierReply(ctx, before); found || err != nil {
		return a, err
	}
	// A stopped run takes no request now, but would act on one kept for a
	// later reset or resume: so none is sent.
	if before.Status.Stopped() {
		return zero, fmt.Errorf("%w: run %s is %s", ErrNoReply, before.Run, before.Status)
	}
	if err := workflow.Send(ctx, h, to, sig, Request[Q]{ID: id, Body: q}, send...); err != nil {
		return zero, err
	}
	poll := settingsOf(opts).poll
	t := time.NewTimer(poll)
	defer t.Stop()
	for {
		if a, found, err := request.readReply(ctx); found || err != nil {
			return a, err
		}
		t.Reset(poll)
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-t.C:
		}
	}
}

// pendingRequest is one request of Ask, while its reply is looked for.
type pendingRequest[A any] struct {
	h         Asker
	to        workflow.RunRef
	reply     string // the id of the Run that answers it
	maybeSent bool   // it may have been sent before: its id is derived from a call
	sentIn    int    // the run's generation just before it was sent
}

// findEarlierReply looks, before anything is sent, for the reply that an earlier
// try of the same call got. A derived id makes a reply in any generation this
// request's: a try that runs again after the run continued as new finds it in
// the generation that answered. The delivery id outlives generations, so a
// request sent again would be dropped and never answered; a host that cannot
// read ended generations cannot rule that out, so Ask refuses.
func (p pendingRequest[A]) findEarlierReply(ctx context.Context, before journal.View) (A, bool, error) {
	if a, found, err := findReply[A](before, p.reply); found || err != nil || !p.maybeSent || before.Generation <= 1 {
		return a, found, err
	}
	var zero A
	all, ok := p.h.(allExporter)
	if !ok {
		return zero, false, fmt.Errorf("%w: run %s continued as new, and this host cannot read its ended generations for an earlier try's reply", ErrNoReply, before.Run)
	}
	views, err := all.ExportAll(ctx, p.to)
	if err != nil {
		return zero, false, err
	}
	for _, g := range views {
		if a, found, err := findReply[A](g, p.reply); found || err != nil {
			return a, found, err
		}
	}
	return zero, false, nil
}

// readReply reads the run once, after the request was sent. It fails when no
// reply can come any more: the run stopped, started again, or is where Ask cannot
// follow it.
func (p pendingRequest[A]) readReply(ctx context.Context) (A, bool, error) {
	var zero A
	v, err := p.h.Export(ctx, p.to)
	if err != nil {
		return zero, false, err
	}
	if v.Generation < p.sentIn {
		return zero, false, fmt.Errorf("%w: run %s started again from generation %d", ErrNoReply, v.Run, v.Generation)
	}
	views := []journal.View{v}
	if v.Generation > p.sentIn {
		all, ok := p.h.(allExporter)
		if !ok {
			// A request not taken yet moved into the new generation: a
			// reply already there is returned; Ask waits no longer, since
			// it cannot tell whether an ended generation answered.
			if a, found, err := findReply[A](v, p.reply); found || err != nil {
				return a, found, err
			}
			return zero, false, fmt.Errorf("%w: run %s continued as new, and this host cannot read its ended generations", ErrNoReply, v.Run)
		}
		if views, err = all.ExportAll(ctx, p.to); err != nil {
			return zero, false, err
		}
	}
	for _, g := range views {
		if g.Generation < p.sentIn {
			continue
		}
		if a, found, err := findReply[A](g, p.reply); found || err != nil {
			return a, found, err
		}
		// A reply an attempt saved before a reset ended it is history.
		// The new attempt may take the request again (a reset keeps it
		// unless it drops signals) and reply anew, so asking again may
		// act on it twice: the caller decides.
		if repliedBeforeReset(g, p.reply) {
			return zero, false, fmt.Errorf("%w: run %s answered in an attempt a reset ended", ErrNoReply, g.Run)
		}
	}
	if v.Status.Stopped() {
		return zero, false, fmt.Errorf("%w: run %s is %s", ErrNoReply, v.Run, v.Status)
	}
	return zero, false, nil
}

// findReply looks for the reply among a generation's current records: one an
// older attempt saved is history.
func findReply[A any](v journal.View, want string) (A, bool, error) {
	var a A
	for _, r := range v.Records {
		if r.Kind != journal.KindRun || r.ID != want {
			continue
		}
		switch r.Status {
		case journal.StatusDone:
			if c := r.OutputCodec(); c != journal.JSONCodec {
				return a, true, fmt.Errorf("%w: reply %s is sealed by codec %q, which Ask does not open", workflow.ErrDecode, want, c)
			}
			if err := json.Unmarshal(r.Output, &a); err != nil {
				return a, true, fmt.Errorf("%w: reply %s: %v", workflow.ErrDecode, want, err)
			}
			return a, true, nil
		case journal.StatusFailed:
			msg := "failed"
			if r.Err != nil {
				msg = r.Err.Msg
			}
			return a, true, fmt.Errorf("%w: reply %s: %s", ErrReplyFailed, want, msg)
		}
	}
	return a, false, nil
}

// requestID names one request. Inside a call it is derived from the call's
// key, the target run, the signal and the request, and sent as the delivery
// id, so a try that runs again reaches the same request (and its reply)
// instead of sending a second one; two equal asks in one call are one
// request. Outside a call it is random.
func requestID[Q any](ctx context.Context, to workflow.RunRef, sig string, q Q) (string, []workflow.SendOption, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", nil, err
		}
		return hex.EncodeToString(b[:]), nil, nil
	}
	body, err := json.Marshal(q)
	if err != nil {
		return "", nil, fmt.Errorf("%w: update: the request: %v", workflow.ErrMisuse, err)
	}
	h := sha256.New()
	for _, part := range []string{key, to.Flow, string(to.ID), sig, string(body)} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	id := hex.EncodeToString(h.Sum(nil)[:16])
	return id, []workflow.SendOption{workflow.DeliveryID("update-" + id)}, nil
}

// repliedBeforeReset reports whether an attempt of v's generation that a reset ended
// saved the reply.
func repliedBeforeReset(v journal.View, want string) bool {
	for _, st := range v.Past {
		if st.Generation != v.Generation { // an ended generation, not a reset
			continue
		}
		for _, r := range st.Records {
			if r.Kind == journal.KindRun && r.ID == want {
				return true
			}
		}
	}
	return false
}

// Reply answers a request inside the flow: fn runs once, and its result is
// the reply Ask returns. It must be called in the run that was asked: Ask
// reads that run's records, never a child's.
func Reply[Q, A any](ctx workflow.Ctx, r Request[Q], fn func(context.Context, Q) (A, error)) (A, error) {
	return workflow.Run(ctx, replyID(r.ID), func(c context.Context) (A, error) { return fn(c, r.Body) })
}
