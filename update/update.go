package update

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Request is the value of the signal that Ask sends. The flow gives it to Reply.
// Only a test makes one by hand.
type Request[Q any] struct {
	// ID names the request. Its reply is the call "reply-" and the ID, so it is at most
	// 122 bytes of letters, digits and "._-:@+=": Reply fails with workflow.ErrMisuse for
	// another.
	ID   string `json:"id"`
	Body Q      `json:"body"` // the question
}

// Asker is a host whose runs' histories can be read: history.Of(eng), of
// package engine/history. It gets no more methods.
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

// payloadOpener is the optional ability to open what the codec of the host
// sealed, which history.Of(eng) has.
type payloadOpener interface {
	OpenPayload(ctx context.Context, codec string, info journal.CodecInfo, b []byte) ([]byte, error)
}

// ErrNoReply means that the run stopped (ended, failed or changed), started
// again, or moved on where Ask cannot follow it, without answering the request;
// or that a reset sent its reply to history. In that last case the run may still take
// the request again and reply anew, so a caller that asks again may have it
// acted on twice.
//
// A flow that calls Reply for each request it takes never took this one when its run is
// done, was not reset, and never went on with ContinueAsNew: the answer is then a sure no.
// It is one after ContinueAsNew too when the run keeps its generations (engine.Retention)
// and the host reads them, as history.Of does. Only a later reset of the run could still
// take the request. Whether the run is done, Info of the Handle or of the engine says: its
// Status is then workflow.StatusDone.
var ErrNoReply = errors.New("update: the run ended without a reply")

// ErrReplyFailed means that the flow answered the request with an error. The
// message is that of the saved error. The flow may have acted on the request all the same.
var ErrReplyFailed = errors.New("update: the reply failed")

// AskOption is an option of Ask, made by Poll.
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

// Poll sets how often Ask reads the run's history. A longer time is easier on the
// database, and the answer comes later. Zero or less is DefaultPoll. It is real time,
// also when the engine has a fake clock.
func Poll(d time.Duration) AskOption { return pollOption(d) }

// replyID is the id of the Run that answers the request.
func replyID(request string) string { return "reply-" + request }

// Ask sends q to the run and waits for its reply. With an engine, h is
// history.Of(eng), of package engine/history. A reply that failed is
// ErrReplyFailed, and a run that ends without one ErrNoReply. A run asked by its
// key has to be started with workflow.KeepKey, or the request is refused with
// workflow.ErrMisuse.
//
// A run that has stopped before the send gets no request: Ask returns ErrNoReply
// at once. A run that stops just after that look keeps the request, so a later
// reset or resume may still act on it. A wish that must not be lost while the run
// stands as failed, such as a cancel by a customer, goes by workflow.Send of a plain
// signal: the failed run keeps it, and the flow reads it when somebody has mended the run.
// Nobody gets a reply then, so tell the customer that the wish is noted.
//
// A reply that was encrypted (codec.Encrypted) is opened with the codec of the
// engine. An engine without that codec, or without the run's key, could not read it:
// Ask then says so and sends nothing. It goes by what the run has saved, so it cannot
// tell for a run that began before encryption was turned on and finished no call
// since: such a reply fails with workflow.ErrDecode after the flow has acted. A key
// service that does not answer before the send is an error at once. Once the
// request is sent, Ask asks that service again until ctx ends.
//
// Inside a call, a try that runs again asks the same request and gets its reply, in
// whichever generation answered it. So does an action that a reset makes again with the same
// input. A workflow.Run that a reset makes again asks anew, and the run may act twice: ask
// in a workflow.Do. Two equal questions to one run in one call are one request. A run past
// its first generation, on a host that cannot read ended generations, gives ErrNoReply
// without a send. When the generation that answered was pruned (engine.Retention), the run
// remembers neither the reply nor the request, so a try that comes after that asks anew and
// the run may act twice. That needs a call that was cut off and goes on later than the
// retention.
//
// When ctx ends first, the error names the cause of ctx, and the run may still act on the
// request. No error of Ask is workflow.IsPermanent, whoever marked it, since an earlier try may
// have sent the request: an action that is sure of its no puts workflow.Permanent around it.
func Ask[Q, A any](ctx context.Context, h Asker, to workflow.RunRef, sig workflow.Signal[Request[Q]], q Q, opts ...AskOption) (A, error) {
	a, err := ask[Q, A](ctx, h, to, sig, q, settingsOf(opts).poll)
	return a, hostkit.Untold(hostkit.WhyEnded(context.Cause(ctx), err, ErrNoReply, ErrReplyFailed, workflow.ErrNotFound, workflow.ErrRunEnded,
		workflow.ErrMisuse, workflow.ErrUnsupported, workflow.ErrDecode))
}

// ask is Ask, with the error of a read that ctx cut off as the store gave it.
func ask[Q, A any](ctx context.Context, h Asker, to workflow.RunRef, sig workflow.Signal[Request[Q]], q Q, poll time.Duration) (A, error) {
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
	if err := canOpen(ctx, h, before); err != nil {
		return zero, err
	}
	if err := workflow.Send(ctx, h, to, sig, Request[Q]{ID: id, Body: q}, send...); errors.Is(err, workflow.ErrRunEnded) { // since the look above
		return zero, fmt.Errorf("%w: %w", ErrNoReply, err)
	} else if err != nil {
		return zero, err
	}
	t := time.NewTimer(poll)
	defer t.Stop()
	for {
		a, found, err := request.readReply(ctx)
		locked := found && journal.Temporary(err) // it is there, and the key service does not answer now
		if (found || err != nil) && !locked {
			return a, err
		}
		t.Reset(poll)
		select {
		case <-ctx.Done():
			if locked {
				return zero, errors.Join(context.Cause(ctx), err)
			}
			return zero, context.Cause(ctx)
		case <-t.C:
		}
	}
}

// canOpen refuses a host that cannot read what this run saves: the run would act on
// the request, and nobody could read its reply. It tries the run's input, and the
// newest result of a call: encryption may have been turned on since the run began.
func canOpen(ctx context.Context, h Asker, v journal.View) error {
	_, err := open(ctx, h, v, v.InputCodec, "", journal.PayloadInput, v.Input)
	for _, r := range slices.Backward(v.Records) {
		if err == nil && r.Status == journal.StatusDone && (r.Kind == journal.KindDo || r.Kind == journal.KindRun) {
			_, err = open(ctx, h, v, r.OutputCodec(), r.Key, journal.PayloadOutput, r.Output)
			break
		}
	}
	if err == nil {
		return nil
	}
	return fmt.Errorf("update: nothing was sent now, since the reply could not be read: %w", err)
}

// open is the plain JSON of a payload of v, which the codec of that name wrote.
func open(ctx context.Context, h Asker, v journal.View, codec, key string, what journal.Payload, b []byte) ([]byte, error) {
	if codec == "" || codec == journal.JSONCodec {
		return b, nil
	}
	o, ok := h.(payloadOpener)
	if !ok {
		return nil, fmt.Errorf("%w: codec %q wrote it, and this host opens no payloads: use history.Of(eng)", workflow.ErrUnsupported, codec)
	}
	info := journal.CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Key: key, Payload: what, Labels: v.Labels}
	plain, err := o.OpenPayload(ctx, codec, info, b)
	if err != nil && !journal.Temporary(err) && !errors.Is(err, workflow.ErrUnsupported) {
		return nil, fmt.Errorf("%w: %w", workflow.ErrDecode, err)
	}
	return plain, err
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
// the generation that answered. The run remembers the delivery as long as that
// generation is kept, so a request sent again would be dropped and never answered;
// a host that cannot read ended generations cannot rule that out, so Ask refuses.
func (p pendingRequest[A]) findEarlierReply(ctx context.Context, before journal.View) (A, bool, error) {
	if a, found, err := findReply[A](ctx, p.h, before, p.reply); found || err != nil || !p.maybeSent || before.Generation <= 1 {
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
		if a, found, err := findReply[A](ctx, p.h, g, p.reply); found || err != nil {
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
			if a, found, err := findReply[A](ctx, p.h, v, p.reply); found || err != nil {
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
		if a, found, err := findReply[A](ctx, p.h, g, p.reply); found || err != nil {
			return a, found, err
		}
	}
	// A reply an attempt saved before a reset ended it is history.
	// The new attempt may take the request again (a reset keeps it
	// unless it drops signals) and reply anew, so asking again may
	// act on it twice: the caller decides. This comes after the loop: a
	// later attempt may have given the reply in an ended generation.
	for _, g := range views {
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
func findReply[A any](ctx context.Context, h Asker, v journal.View, want string) (A, bool, error) {
	var a A
	for _, r := range v.Records {
		if r.Kind != journal.KindRun || r.ID != want {
			continue
		}
		switch r.Status {
		case journal.StatusDone:
			plain, err := open(ctx, h, v, r.OutputCodec(), r.Key, journal.PayloadOutput, r.Output)
			if err != nil {
				return a, true, fmt.Errorf("reply %s, which the run has given: %w", want, err)
			}
			if err := hostkit.Decode(plain, &a); err != nil {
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

// requestDigits is how many hex digits of a hash name a request.
const requestDigits = 32

// requestID names one request. Inside a call it is derived from the call's
// key, the target run, the signal and the request, and sent as the delivery
// id, so a try that runs again reaches the same request (and its reply)
// instead of sending a second one; two equal asks in one call are one
// request. Outside a call it is random. The id is saved readable, so it is hashed as
// the run's own keys are: under the hash key of a codec that encrypts.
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
	runKey := to.Key
	if to.ID != "" { // the id names the run, whatever the key says
		runKey = ""
	}
	hash, err := hostkit.HashInCall(ctx, []byte(strings.Join([]string{key, to.Flow, string(to.ID), runKey, sig, string(body)}, "\x00")))
	if err != nil {
		return "", nil, err
	}
	id := hash[:requestDigits]
	return id, []workflow.SendOption{workflow.DeliveryID("update-" + id)}, nil
}

// repliedBeforeReset reports whether an attempt that a reset ended saved the reply, also
// one of another generation: a child that a reset of its parent starts again is in its first
// generation once more. A reply that was still to be tried again had not answered.
func repliedBeforeReset(v journal.View, want string) bool {
	for _, st := range v.Past {
		if st.Continued { // an ended generation, not a reset: its reply is found where it is
			continue
		}
		for _, r := range st.Records {
			if r.Kind == journal.KindRun && r.ID == want && (r.Status == journal.StatusDone || r.Status == journal.StatusFailed) {
				return true
			}
		}
	}
	return false
}

// Reply answers a request inside the flow: the result of fn is saved, and is the reply
// Ask returns. It is a workflow.Run: a worker that dies in fn, or a reset that goes back
// over it, makes fn run again, so an effect belongs in a Do of its own. It takes no options:
// the [workflow.Retry] given to the flow's Define holds for it, and without one the first
// error of fn is the reply. It must be called
// in the run that was asked: Ask reads that run's records, never a child's.
func Reply[Q, A any](ctx workflow.Ctx, r Request[Q], fn func(context.Context, Q) (A, error)) (A, error) {
	return workflow.Run(ctx, replyID(r.ID), func(c context.Context) (A, error) { return fn(c, r.Body) })
}
