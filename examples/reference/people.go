package reference

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

// Decision is a manager's answer.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
	Note     string `json:"note,omitempty"`
}

// Approval carries a Decision into a waiting report.
var Approval = workflow.NewSignal[Decision]("approval")

// Report is an expense report.
type Report struct {
	ID       string `json:"id"`
	Manager  string `json:"manager"`
	Director string `json:"director"`
	Cents    int64  `json:"cents"`
}

// Expense asks the manager, and the director when the manager did not answer
// in 48 hours. It holds no worker while it waits. Start it with a kept key, so
// the web app can answer by the report's id.
func Expense(s *Shop) workflow.Flow[Report, string] {
	pay := service(s, "payroll.reimburse", func(Report, int) bool { return true })
	return workflow.Define("expense.approve", func(ctx workflow.Ctx, r Report) (string, error) {
		if _, err := workflow.Do(ctx, "ask-manager", s.mail(), Mail{To: r.Manager, Template: "approve"}); err != nil {
			return "", err
		}
		d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			if _, err := workflow.Do(ctx, "escalate", s.mail(), Mail{To: r.Director, Template: "approve"}); err != nil {
				return "", err
			}
			d, err = workflow.Wait(ctx, "approval-2", Approval, workflow.Timeout(24*time.Hour))
		}
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			return "expired", nil
		case err != nil:
			return "", err
		case !d.Approved:
			return "rejected by " + d.By, nil
		}
		_, err = workflow.Do(ctx, "pay", pay, r)
		return "paid, approved by " + d.By, err
	}, workflow.Accepts(Approval))
}

// Signup is a customer on trial.
type Signup struct {
	Email   string `json:"email"`
	Account string `json:"account"`
}

// Trial welcomes a customer and, thirty days later, nudges the ones who have
// not paid. For those days the run is a row with a date.
func Trial(s *Shop, paid func(ctx context.Context, account string) (bool, error)) workflow.Flow[Signup, bool] {
	return workflow.Define("trial.followup", func(ctx workflow.Ctx, u Signup) (bool, error) {
		if _, err := workflow.Do(ctx, "welcome", s.mail(), Mail{To: u.Email, Template: "welcome"}); err != nil {
			return false, err
		}
		if err := workflow.Sleep(ctx, "trial", 30*24*time.Hour); err != nil {
			return false, err
		}
		has, err := workflow.Run(ctx, "paid", func(ctx context.Context) (bool, error) { return paid(ctx, u.Account) }, workflow.ReadOnly())
		if err != nil || has {
			return false, err
		}
		_, err = workflow.Do(ctx, "nudge", s.mail(), Mail{To: u.Email, Template: "trial-ended"})
		return true, err
	})
}

// Turn is what the agent said: a question, or nothing when it is done.
type Turn struct {
	Session  string `json:"session"`
	Question string `json:"question,omitempty"`
}

// Prompt is one request to the agent. Turn is its identity: two equal answers
// in one session are two requests.
type Prompt struct {
	Session string `json:"session,omitempty"`
	Turn    int    `json:"turn"`
	Text    string `json:"text"`
}

// Reply answers the agent's question.
var Reply = workflow.NewSignal[string]("reply")

// BuildFeature runs an agent that may ask its owner a question, any number of
// times. While the owner thinks, nothing runs.
func BuildFeature(agent workflow.Action[Prompt, Turn]) workflow.Flow[string, string] {
	return workflow.Define("feature.build", func(ctx workflow.Ctx, task string) (string, error) {
		turn, err := workflow.Do(ctx, "agent", agent, Prompt{Text: task}, workflow.Timeout(2*time.Hour))
		for n := 1; err == nil && turn.Question != ""; n++ {
			if err := workflow.Event(ctx, "asked", turn.Question); err != nil { // what the run page shows
				return "", err
			}
			answer, err := workflow.Wait(ctx, "answer", Reply)
			if err != nil {
				return "", err
			}
			if turn, err = workflow.Do(ctx, "agent", agent, Prompt{Session: turn.Session, Turn: n, Text: answer}, workflow.Timeout(2*time.Hour)); err != nil {
				return "", err
			}
		}
		return turn.Session, err
	}, workflow.Queue("builder-1"), workflow.Accepts(Reply))
}

// TicketEvent moves a support ticket.
type TicketEvent struct {
	Name string `json:"name"`
	By   string `json:"by"`
}

// TicketState is a ticket: all a next generation needs of the last one.
type TicketState struct {
	ID    string `json:"id"`
	State string `json:"state"`
	Moves int    `json:"moves"`
}

// TicketEvents moves a ticket by one event.
var TicketEvents = workflow.NewSignal[TicketEvent]("event")

var transitions = map[string]map[string]string{
	"open":             {"assign": "assigned"},
	"assigned":         {"reply": "waiting-customer", "resolve": "closed"},
	"waiting-customer": {"customer-reply": "assigned", "timeout": "closed"},
}

type enterInput struct {
	Ticket string `json:"ticket"`
	Move   int    `json:"move"` // the transition's own number: a ticket enters one state many times
	State  string `json:"state"`
	By     string `json:"by"`
}

// Ticket is a state machine as a loop. It lives for months, so every
// perGeneration events it continues as new, which keeps its history short.
func Ticket(s *Shop, perGeneration int) workflow.Flow[TicketState, TicketState] {
	enter := service(s, "tickets.enter", func(enterInput, int) bool { return true })
	self := workflow.Ref[TicketState, TicketState]("ticket")
	return workflow.Define("ticket", func(ctx workflow.Ctx, t TicketState) (TicketState, error) {
		for n := 0; t.State != "closed"; n++ {
			if n == perGeneration {
				return t, self.ContinueAsNew(ctx, t)
			}
			if err := workflow.Progress(ctx, t); err != nil {
				return t, err
			}
			ev, err := workflow.Wait(ctx, "event", TicketEvents, workflow.Timeout(7*24*time.Hour))
			if errors.Is(err, workflow.ErrTimeout) {
				ev = TicketEvent{Name: "timeout"}
			} else if err != nil {
				return t, err
			}
			next, ok := transitions[t.State][ev.Name]
			if !ok {
				continue // it means nothing in this state
			}
			if _, err := workflow.Do(ctx, "enter", enter, enterInput{Ticket: t.ID, Move: t.Moves, State: next, By: ev.By}); err != nil {
				return t, err
			}
			t.State, t.Moves = next, t.Moves+1
		}
		return t, nil
	}, workflow.Accepts(TicketEvents))
}

// Release is a version to put on a server.
type Release struct {
	App     string `json:"app"`
	Version string `json:"version"`
}

// Step is a deploy action that can rehearse itself.
type Step struct {
	Service[Release, string]
	Rehearsed *[]string
}

// CanDryRun implements workflow.DryRunner.
func (Step) CanDryRun() bool { return true }

// DryRun implements workflow.DryRunner: it says what it would do. Branches
// rehearse at the same time, so it takes the shop's lock.
func (s Step) DryRun(_ context.Context, r Release) (string, error) {
	s.shop.mu.Lock()
	defer s.shop.mu.Unlock()
	*s.Rehearsed = append(*s.Rehearsed, fmt.Sprintf("would %s %s:%s", s.name, r.App, r.Version))
	return "", nil
}

// Deploy builds two images side by side, asks before it goes on, and switches.
// On a laptop it runs with RunInline and a file store; `DryRun` prints the
// plan.
func Deploy(s *Shop, plan *[]string) workflow.Flow[Release, string] {
	step := func(name string) Step {
		return Step{service(s, name, func(r Release, _ int) string { return r.App + ":" + r.Version }), plan}
	}
	return workflow.Define("deploy", func(ctx workflow.Ctx, r Release) (string, error) {
		web := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "build-web", step("build"), Release{r.App + "-web", r.Version})
		})
		api := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "build-api", step("build"), Release{r.App + "-api", r.Version})
		})
		if _, err := web.Get(ctx); err != nil {
			return "", err
		}
		if _, err := api.Get(ctx); err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "ask", "switch "+r.App+" to "+r.Version+"?"); err != nil {
			return "", err
		}
		d, err := workflow.Wait(ctx, "go-ahead", Approval)
		if err != nil || !d.Approved {
			return "stopped", err
		}
		return workflow.Do(ctx, "switch", step("switch"), r)
	}, workflow.Accepts(Approval))
}
