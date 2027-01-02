package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// lateCodec answers only when its ctx has ended, with an error of its own.
type lateCodec struct{ journal.Codec }

var errLate = errors.New("late")

func (lateCodec) Name() string { return "late" }

func (lateCodec) Marshal(ctx context.Context, _ journal.CodecInfo, _ any) ([]byte, error) {
	<-ctx.Done()
	return nil, errLate
}

func (lateCodec) Unmarshal(ctx context.Context, _ journal.CodecInfo, _ []byte, _ any) error {
	<-ctx.Done()
	return errLate
}

type lateHasher struct{}

func (lateHasher) KeyHashID() string { return "h1" }

func (lateHasher) KeyHash(ctx context.Context, _ string, _ []byte) ([]byte, error) {
	<-ctx.Done()
	return nil, errLate
}

type oneKey struct{}

func (oneKey) Holds(need string) bool { return need == "seal:k1" }

// The codec that the engine calls has what the app's codec has, and nothing more: a pass
// that finds a KeyHasher hashes with it. Each call that reaches its time is a
// deadline, and one whose caller ended is not.
func TestTheBoundedCodecIsTheAppsWithATime(t *testing.T) {
	late := lateCodec{hostkit.JSON}
	for name, c := range map[string]journal.Codec{
		"plain": late,
		"hashes": struct {
			lateCodec
			lateHasher
		}{late, lateHasher{}},
		"holds": struct {
			lateCodec
			oneKey
		}{late, oneKey{}},
		"both": struct {
			lateCodec
			lateHasher
			oneKey
		}{late, lateHasher{}, oneKey{}},
	} {
		t.Run(name, func(t *testing.T) {
			b := boundCodec(c, time.Millisecond)
			hasher, hashes := b.(journal.KeyHasher)
			holder, holds := b.(journal.KeyHolder)
			_, wasHasher := c.(journal.KeyHasher)
			_, wasHolder := c.(journal.KeyHolder)
			if b.Name() != "late" || hashes != wasHasher || holds != wasHolder {
				t.Fatalf("%s, hashes %v, holds %v", b.Name(), hashes, holds)
			}
			if holds && (!holder.Holds("seal:k1") || holder.Holds("seal:k2")) {
				t.Error("it holds other keys")
			}
			calls := map[string]func(context.Context) error{
				"Marshal":   func(ctx context.Context) error { _, err := b.Marshal(ctx, journal.CodecInfo{}, nil); return err },
				"Unmarshal": func(ctx context.Context) error { return b.Unmarshal(ctx, journal.CodecInfo{}, nil, nil) },
			}
			if hashes {
				if hasher.KeyHashID() != "h1" {
					t.Error(hasher.KeyHashID())
				}
				calls["KeyHash"] = func(ctx context.Context) error { _, err := hasher.KeyHash(ctx, "h1", nil); return err }
			}
			ended, end := context.WithCancel(t.Context())
			end()
			for what, ask := range calls {
				if err := ask(t.Context()); !errors.Is(err, errLate) || !journal.Temporary(err) {
					t.Errorf("%s out of time: %v", what, err)
				}
				if err := ask(ended); !errors.Is(err, errLate) || journal.Temporary(err) {
					t.Errorf("%s for a caller that ended: %v", what, err)
				}
			}
		})
	}
	if c := boundCodec(hostkit.JSON, time.Second); c != hostkit.JSON {
		t.Errorf("JSON waits for nobody, and is wrapped: %T", c)
	}
}
