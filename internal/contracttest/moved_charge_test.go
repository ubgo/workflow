package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The first attempt pays 5, then asks card for 7 at pay#1 and gets no reply. The second one
// asks for 7 at pay#0, and card says no to 9 at pay#1. When card answered for the 7 under the
// key it had seen, the refusal has nothing older to tell. When another action did, or card
// had got the first 7 with no key, nothing answers for the first 7, and the error at its
// place has to say so: a flow that hears a plain no pays in another way beside it.
func TestARefusalTellsOfAChargeThatNothingAnswered(t *testing.T) {
	for name, c := range map[string]struct {
		second  string // the action that makes the 7 again
		noKey   bool   // the first 7 went out with no key
		refused bool   // the 7 is refused the second time
		says    string // "": a plain no
	}{
		"the same action":                  {"card", false, false, ""},
		"the same action says no":          {"card", false, true, ""},
		"another action":                   {"bank", false, false, "with another input and got no answer"},
		"another action says no":           {"bank", false, true, "with another input and got no answer"},
		"the same action, no key at first": {"card", true, false, "with another input and got no answer"},
	} {
		t.Run(name, func(t *testing.T) {
			attempt, keys := 1, map[string]string{}
			act := func(name string, keyed bool) workflow.Action[string, string] {
				return funcAct[string, string]{name, keyed, func(ctx context.Context, in string) (string, error) {
					if keyed {
						keys[fmt.Sprint(name, in, " of ", attempt)] = callKey(ctx)
					}
					switch {
					case in == "9", in == "7" && attempt == 2 && c.refused:
						return "", errNo
					case in == "7" && attempt == 1:
						return "", errLost
					}
					return "ok", nil
				}}
			}
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				if attempt == 1 {
					if _, err := workflow.Do(ctx, "pay", act("card", !c.noKey), "5"); err != nil {
						return "", err
					}
					return workflow.Do(ctx, "pay", act("card", !c.noKey), "7")
				}
				if _, err := workflow.Do(ctx, "pay", act(c.second, true), "7"); (err != nil) != c.refused {
					t.Errorf("setting: the second 7 ended with %v", err)
				}
				_, heard = workflow.Do(ctx, "pay", act("card", true), "9")
				return "", heard
			})
			st := journal.NewMemoryJournal()
			run := func(opts ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, fl, "x", append(opts, workflow.Store(st), workflow.RunIDOf("r"))...)
				return err
			}
			if err := run(); err == nil || workflow.IsPermanent(err) {
				t.Fatalf("setting: the first attempt has to end with no answer for 7: %v", err)
			}
			attempt = 2
			if err := run(workflow.ResetFrom("pay#0")); err == nil || heard == nil {
				t.Fatalf("setting: 9 has to be refused: %v, %v", err, heard)
			}
			if first, again := keys["card7 of 1"], keys[c.second+"7 of 2"]; again == "" || !c.noKey && first != again {
				t.Fatalf("setting: both have to send 7 under one key: %q", keys)
			}
			if plain := workflow.IsPermanent(heard); plain != (c.says == "") {
				t.Errorf("the flow hears a plain no: %v, want %v: %v", plain, c.says == "", heard)
			}
			if c.says == "" && strings.Contains(heard.Error(), "an earlier attempt") || !strings.Contains(heard.Error(), c.says) {
				t.Errorf("the flow hears %q, want %q in it", heard, c.says)
			}
		})
	}
}

// The codec refuses for good to hash the input of a call, and the flow goes on without it
// and waits. Its failure is saved, so a later pass has nothing to hash: a key service that is
// away then does not hold the run.
func TestAFailedCallIsNotHashedAgain(t *testing.T) {
	codec, pass := &xorCodec{key: 7, hash: "k1"}, 0
	ok := workflow.NewSignal[string]("ok")
	act := keyedAct("card", func(context.Context, string) (string, error) { return "ok", nil })
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		if pass++; pass == 1 {
			codec.dumb = errors.New("this input cannot be hashed")
		} else {
			codec.dumb = outage{}
		}
		_, err := workflow.Do(ctx, "pay", act, "5")
		codec.dumb = nil
		if err == nil {
			t.Error("setting: the call has to fail")
		}
		return workflow.Wait(ctx, "ok", ok)
	}, workflow.Accepts(ok))
	st := journal.NewMemoryJournal()
	run := func(opts ...workflow.InlineOption) (string, error) {
		opts = append(opts, workflow.Store(journal.WithCodec(st, codec)), workflow.RunIDOf("r"))
		return workflow.RunInline(bg, fl, "x", opts...)
	}
	if _, err := run(); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("setting: the first pass has to wait: %v", err)
	}
	codec.dumb = nil
	yes := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil })
	if out, err := run(yes); err != nil || out != "yes" || pass < 2 {
		t.Errorf("pass %d ended with %q and %v, want yes: the failed call was hashed again", pass, out, err)
	}
}
