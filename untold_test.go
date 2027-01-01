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
