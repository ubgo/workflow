// Command v02 is the app of the page "Moving from v0.2" before the move: three
// workflows written for v0.2. main_test.go of the example runs it on the v0.2
// library and checks that it prints what the moved app prints.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/ubgo/workflow"
)

type Customer struct {
	Email string `json:"email"`
}

// snippet:job
func Welcome(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name:  "welcome",
		Retry: workflow.RetryPolicy{Max: 2, Backoff: workflow.Backoff{Initial: time.Minute}},
		Steps: []workflow.Step{{
			Name: "send",
			Run: workflow.Define(func(ctx context.Context, c Customer) (string, error) {
				return s.Mail(ctx, c.Email, "welcome")
			}),
		}},
	}
}

// snippet:end

// snippet:steps
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

// Paid is the output of the step charge, and so the input of ship.
type Paid struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
}

func Checkout(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name:  "checkout",
		Retry: workflow.RetryPolicy{Max: 2, Backoff: workflow.Backoff{Initial: time.Minute}},
		Steps: []workflow.Step{
			{Name: "charge", Run: workflow.Define(func(ctx context.Context, o Order) (Paid, error) {
				info, _ := workflow.StepInfoFrom(ctx)
				id, err := s.Charge(ctx, info.RunID.String()+"/charge", o.Cents)
				return Paid{Order: o.ID, Charge: id}, err
			})},
			{Name: "ship", After: []string{"charge"}, Run: workflow.Define(func(ctx context.Context, p Paid) (string, error) {
				return s.Ship(ctx, p.Order, p.Charge)
			})},
		},
	}
}

// snippet:end

// snippet:wait
type RefundRequest struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

func Refund(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name: "refund",
		Steps: []workflow.Step{
			{Name: "request", Run: workflow.Define(func(ctx context.Context, r RefundRequest) (RefundRequest, error) {
				return r, nil // only so that pay gets it
			})},
			{Name: "approval", Wait: &workflow.WaitSpec{
				Event:   "refund.decided",
				KeyFrom: workflow.KeyFunc(func(j workflow.Job) string { return j.Labels["refund"] }),
				Timeout: 72 * time.Hour,
			}},
			{Name: "pay", After: []string{"request", "approval"}, Run: workflow.Define(func(ctx context.Context, in struct {
				Request  RefundRequest `json:"request"`
				Approval Decision      `json:"approval"`
			}) (string, error) {
				if !in.Approval.Approved {
					return "refused by " + in.Approval.By, nil
				}
				info, _ := workflow.StepInfoFrom(ctx)
				return s.PayBack(ctx, info.RunID.String()+"/pay", in.Request.Cents)
			})},
		},
		OnFailure: workflow.Define(func(ctx context.Context, r RefundRequest) (string, error) {
			return s.Mail(ctx, "desk@example.com", "no refund for "+r.ID)
		}),
	}
}

// snippet:end

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "v02:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	s := &Shop{busy: map[string]int{"mail": 2, "courier": 1}}
	noWait := workflow.InlineSleep(func(context.Context, time.Duration) error { return nil })
	start := func(wf workflow.Workflow, in any, last string, opts ...workflow.InlineOption) error {
		fmt.Printf("%s:\n", wf.Name)
		job, err := workflow.JobOf(wf.Name, in)
		if err != nil {
			return err
		}
		if r, ok := in.(RefundRequest); ok {
			job.Labels = map[string]string{"refund": r.ID}
		}
		res, err := workflow.RunInline(ctx, wf, job, append(opts, noWait)...)
		if err != nil {
			return err
		}
		var out string
		if err := json.Unmarshal(res.Outputs[last], &out); err != nil {
			return err
		}
		fmt.Printf("  result %s\n", out)
		return nil
	}
	decided := func(id string) workflow.InlineOption {
		return workflow.InlineEvents(workflow.Event{Name: "refund.decided", Key: id, Payload: []byte(`{"approved":true,"by":"maria"}`)})
	}
	if err := start(Welcome(s), Customer{"alice@example.com"}, "send"); err != nil {
		return err
	}
	if err := start(Checkout(s), Order{"o-1", 900}, "ship"); err != nil {
		return err
	}
	if err := start(Refund(s), RefundRequest{"r-1", 900}, "pay", decided("r-1")); err != nil {
		return err
	}
	// The answer for r-1 is not one for r-2, so r-2 times out and OnFailure runs.
	err := start(Refund(s), RefundRequest{"r-2", 500}, "pay", decided("r-1"))
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, workflow.ErrTimeout) {
		return fmt.Errorf("r-2: want a timeout, got %w", err)
	}
	fmt.Println("  result nobody answered")
	return nil
}

// Shop is the world outside: it prints what it does, and each part of it is
// busy for its first calls.
type Shop struct {
	busy map[string]int
	seen map[string]string
}

func (s *Shop) work(part, line, result string) (string, error) {
	if s.busy[part] > 0 {
		s.busy[part]--
		fmt.Printf("  %s is busy\n", part)
		return "", errors.New(part + " is busy")
	}
	fmt.Printf("  %s\n", line)
	return result, nil
}

func (s *Shop) Mail(_ context.Context, to, text string) (string, error) {
	return s.work("mail", "mail to "+to+": "+text, "sent")
}

func (s *Shop) Charge(_ context.Context, key string, cents int64) (string, error) {
	return s.once(key, "bank", fmt.Sprintf("charge %d cents", cents), "ch_1")
}

func (s *Shop) PayBack(_ context.Context, key string, cents int64) (string, error) {
	return s.once(key, "bank", fmt.Sprintf("pay back %d cents", cents), "re_1")
}

func (s *Shop) Ship(_ context.Context, order, charge string) (string, error) {
	return s.work("courier", "ship "+order+", paid with "+charge, "parcel-"+order)
}

// once does the work of one key once.
func (s *Shop) once(key, part, line, result string) (string, error) {
	if r, ok := s.seen[key]; ok {
		return r, nil
	}
	r, err := s.work(part, line, result)
	if err == nil {
		if s.seen == nil {
			s.seen = map[string]string{}
		}
		s.seen[key] = r
	}
	return r, err
}
