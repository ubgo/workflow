package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A detached child that failed is reset through its parent, also when the parent waits or
// is done. It is reset alone once no reset of the parent reaches it. A flow started inside
// an action has no parent, and is always reset alone.
func TestResetOfADetachedChildThatFailed(t *testing.T) {
	const waits, done, goesOn, cancelled = "waits", "is done", "continued as new", "was cancelled"
	for _, way := range []string{"a call", "a spawn", "a start"} {
		for _, parent := range []string{waits, done, goesOn, cancelled} {
			t.Run(way+", and the parent "+parent, func(t *testing.T) {
				t.Parallel()
				r := newRig(t)
				var mended atomic.Bool
				letter := workflow.Define("dr-letter", func(ctx workflow.Ctx, v in) (out, error) {
					return workflow.Run(ctx, "send", func(context.Context) (out, error) {
						if !mended.Load() {
							return out{}, workflow.Permanent(errors.New("the mail service is down"))
						}
						return out{N: 1}, nil
					})
				})
				leave := workflow.NewSignal[string]("leave")
				member := workflow.Define("dr-member", func(ctx workflow.Ctx, v in) (out, error) {
					if v.ID == "a" {
						switch way {
						case "a call": // it fails, and the member goes on
							_, _ = workflow.Call(ctx, "letter", letter, v, workflow.Detach())
						case "a spawn":
							g, err := workflow.Spawn(ctx, "letter", letter, []in{v}, workflow.Detach())
							if err != nil {
								return out{}, err
							}
							if _, err := workflow.Wait(ctx, "ended", g.Done()); err != nil {
								return out{}, err
							}
						case "a start":
							_, err := workflow.Run(ctx, "letter", func(ctx context.Context) (string, error) {
								h, err := letter.Start(ctx, r.eng, v)
								return string(h.Ref().ID), err
							})
							if err != nil {
								return out{}, err
							}
						}
						if parent == goesOn {
							return out{}, workflow.Ref[in, out]("dr-member").ContinueAsNew(ctx, in{ID: "b"})
						}
					}
					if parent == done {
						return out{N: 1}, nil
					}
					_, err := workflow.Wait(ctx, "leave", leave)
					return out{N: 1}, err
				}, workflow.Accepts(leave))
				r.worker(r.eng, defs(member, letter))
				h, err := member.Start(r.ctx, r.eng, in{ID: "a"})
				if err != nil {
					t.Fatal(err)
				}

				r.idle(r.eng)
				kid := r.failedOf("dr-letter")
				if got, want := r.status(h.Ref()), map[bool]workflow.RunStatus{true: workflow.StatusDone, false: workflow.StatusWaiting}[parent == done]; got != want {
					t.Fatalf("the parent is %s, want %s", got, want)
				}
				if parent == cancelled {
					if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
						t.Fatal(err)
					}
					r.idle(r.eng)
				}

				mended.Store(true)
				alone := way == "a start" || parent == goesOn || parent == cancelled
				err = r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "send#0"})
				switch {
				case alone && err != nil:
					t.Fatalf("the reset of the child alone: %v", err)
				case !alone && !errors.Is(err, workflow.ErrMisuse):
					t.Fatalf("the reset of the child alone: got %v, want ErrMisuse", err)
				case !alone:
					if err := r.eng.Resume(r.ctx, kid); !errors.Is(err, workflow.ErrMisuse) {
						t.Fatalf("the resume of the child alone: got %v, want ErrMisuse", err)
					}
					if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "letter#0", KeepDone: true}); err != nil {
						t.Fatalf("the reset of the parent: %v", err)
					}
				}
				r.idle(r.eng)
				if got := r.status(kid); got != workflow.StatusDone {
					t.Fatalf("the letter is %s after the reset, want done", got)
				}
			})
		}
	}
}

// A reset of the parent that makes the call with another input, or as a new request,
// cancels the detached child that failed. Nobody can reset that one any more.
func TestResetOfTheParentReplacesADetachedChild(t *testing.T) {
	for name, req := range map[string]journal.ResetRequest{
		"another input": {From: "text#0"},
		"a new request": {From: "letter#0", NextKey: []string{"letter#0"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			var text atomic.Int32
			letter := workflow.Define("dp-letter", func(ctx workflow.Ctx, v in) (out, error) {
				return workflow.Run(ctx, "send", func(context.Context) (out, error) {
					return out{}, workflow.Permanent(errors.New("the mail service is down"))
				})
			})
			member := workflow.Define("dp-member", func(ctx workflow.Ctx, _ in) (out, error) {
				n, err := workflow.Run(ctx, "text", func(context.Context) (int, error) { return int(text.Add(1)), nil })
				if err != nil {
					return out{}, err
				}
				_, _ = workflow.Call(ctx, "letter", letter, in{ID: fmt.Sprint(n)}, workflow.Detach()) // it fails, and the member goes on
				return out{N: n}, nil
			})
			r.worker(r.eng, defs(member, letter))
			h, err := member.Start(r.ctx, r.eng, in{ID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			old := r.failedOf("dp-letter")
			if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			if again := r.failedOf("dp-letter"); again.ID == old.ID {
				t.Fatal("the parent made no other child")
			}
			if got := r.status(old); got != workflow.StatusCancelled {
				t.Fatalf("the old child is %s, want cancelled", got)
			}
			if err := r.eng.Reset(r.ctx, old, journal.ResetRequest{From: "send#0"}); !errors.Is(err, workflow.ErrRunEnded) {
				t.Fatalf("the reset of the old child: got %v, want ErrRunEnded", err)
			}
		})
	}
}

// While another child of the Spawn is at work, the parent has heard nothing yet, and the
// one that failed is reset alone.
func TestResetOfAChildWhileAnotherWorks(t *testing.T) {
	r := newRig(t)
	var mended atomic.Bool
	release := make(chan struct{})
	letter := workflow.Define("dw-letter", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "send", func(context.Context) (out, error) {
			if v.ID == "slow" {
				hold(t, release)
			} else if !mended.Load() {
				return out{}, workflow.Permanent(errors.New("the mail service is down"))
			}
			return out{N: 1}, nil
		})
	})
	member := workflow.Define("dw-member", func(ctx workflow.Ctx, _ in) (out, error) {
		g, err := workflow.Spawn(ctx, "letters", letter, []in{{ID: "a"}, {ID: "slow"}}, workflow.Detach())
		if err != nil {
			return out{}, err
		}
		all, err := workflow.Wait(ctx, "ended", g.Done())
		return out{N: all.Succeeded}, err
	})
	r.worker(r.eng, defs(member, letter))
	h, err := member.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	kid := r.failedOf("dw-letter")
	mended.Store(true)
	if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "send#0"}); err != nil {
		t.Fatal(err)
	}
	r.eventually("the letter to be sent", func() bool { return r.status(kid) == workflow.StatusDone })
	close(release)
	if got, err := h.Result(r.ctx); err != nil || got.N != 2 {
		t.Fatalf("got %+v, %v, want both letters sent", got, err)
	}
}
