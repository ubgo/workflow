package workflow

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// refusing is a codec that marks its own errors permanent. It refuses what refuse says.
type refusing struct {
	jsonCodec
	refuse func(info CodecInfo, isSealing bool) bool
}

var errNoKey = errors.New("the key service refuses this payload")

func (c refusing) Marshal(ctx context.Context, info CodecInfo, v any) ([]byte, error) {
	if c.refuse(info, true) {
		return nil, Permanent(errNoKey)
	}
	return c.jsonCodec.Marshal(ctx, info, v)
}

func (c refusing) Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error {
	if c.refuse(info, false) {
		return Permanent(errNoKey)
	}
	return c.jsonCodec.Unmarshal(ctx, info, b, v)
}

// An action runs an order, and the codec refuses to open what it returned. That is no no to
// the action: a reset must send the same key again.
func TestAnActionGetsNoNoFromACodecBelow(t *testing.T) {
	order := Define("order", func(ctx Ctx, _ int) (int, error) { return Do(ctx, "charge", act{}, 1) })
	refuse := refusing{refuse: func(i CodecInfo, isSealing bool) bool {
		return !isSealing && i.Flow == "order" && i.Payload == journal.PayloadOutput && i.Key == ""
	}}
	st := journal.NewMemoryJournal()
	outer := Define("outer", func(ctx Ctx, _ int) (int, error) {
		return Run(ctx, "order", func(ctx context.Context) (int, error) {
			return RunInline(ctx, order, 1, Store(journal.WithCodec(journal.NewMemoryJournal(), refuse)))
		}, Retry(RetryPolicy{Attempts: 1}))
	})
	_, err := RunInline(t.Context(), outer, 1, Store(st), RunIDOf("r"))
	v, verr := st.View(t.Context(), "r")
	if err == nil || IsPermanent(err) || verr != nil || len(v.Records) != 1 || v.Records[0].Definite {
		t.Errorf("%v, records %+v, %v; want a failure that is no no", err, v.Records, verr)
	}
}

// failedHost has a run that failed and that nobody repairs.
type failedHost struct {
	Host
	giveUp func()
}

func (h failedHost) Wait(context.Context, RunRef) (Outcome, error) {
	h.giveUp()
	return Outcome{Status: StatusFailed, Error: "no courier"}, nil
}

// Who waits with Final gives up, for a reason that is marked permanent. The run may have charged.
func TestFinalThatIsGivenUpIsNoNo(t *testing.T) {
	closing := errors.New("the shop closes")
	ctx, stop := context.WithCancelCause(t.Context())
	h := failedHost{giveUp: func() { stop(Permanent(closing)) }}
	fl := Define("order", func(Ctx, int) (int, error) { return 0, nil })
	if _, err := fl.Attach(h, RunRef{ID: "r"}).Final(ctx); !errors.Is(err, closing) || IsPermanent(err) {
		t.Errorf("%v, permanent: %v; want why the ctx ended, and no no", err, IsPermanent(err))
	}
}

// The codec refuses for good to open the input of a run that goes on, so the run stops as
// changed. What it did before stands.
func TestAChangedRunIsNoNo(t *testing.T) {
	saved := (*ErrorCodes)(nil).save(changedBy(unopened{Permanent(errNoKey)}))
	err := runError(nil, RunRef{ID: "r"}, StatusChanged, saved.Msg, saved.Code, nil, "")
	if !isSavedPermanent(saved.Code) || !errors.Is(err, ErrChanged) || IsPermanent(err) {
		t.Errorf("%v with the code %q, permanent: %v; want it changed, and no no", err, saved.Code, IsPermanent(err))
	}
	if code := (*ErrorCodes)(nil).Code(err); isSavedPermanent(code) {
		t.Errorf("an action that returns it is saved with %q", code)
	}
	if both := errors.Join(Permanent(errors.New("declined")), err); IsPermanent(both) || isDefinite(both) {
		t.Errorf("%v: a refusal beside it does not speak for it", both)
	}
	if !isDefinite(Permanent(err)) {
		t.Error("an action that knows that nothing was done may say so around it")
	}
}

// What somebody marked, and is no *RunError, is not permanent at the doors RunInline and
// Result. It keeps its text and all that can be found in it. An error without a mark stays as
// it is.
func TestUntold(t *testing.T) {
	plain := errors.New("the disk is full")
	if untold(nil) != nil || untold(plain) != plain {
		t.Error("an error without a mark was changed")
	}
	no := &RunError{Status: StatusFailed, Err: Permanent(plain)}
	if err := untold(no); err != error(no) || !IsPermanent(err) {
		t.Errorf("%v: a run that did nothing and was refused is permanent", err)
	}
	err := untold(Permanent(&journal.MissingKeyError{Need: "k"}))
	var missing *journal.MissingKeyError
	if IsPermanent(err) || !errors.As(err, &missing) || err.Error() != missing.Error() {
		t.Errorf("%v: want it not permanent, with what it holds", err)
	}
	if both := errors.Join(Permanent(plain), err); IsPermanent(both) {
		t.Errorf("%v: a refusal beside it does not speak for it", both)
	}
}
