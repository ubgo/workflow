package reference

import (
	"context"
	"errors"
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

// Held is money set aside for a report.
type Held struct {
	Report string `json:"report"`
	Hold   string `json:"hold"`
}

// Expense holds the money, asks the manager, and the director when the manager
// did not answer in 48 hours. A yes pays the held money out, anything else
// gives it back. It holds no worker while it waits. Start it with a kept key,
// so the web app can answer by the report's id.
//
// A yes after the 72 hours does not count, and nothing is lost by that. A flow
// that waits for something that happened, such as a parcel that left, looks once
// more before it gives money back: see order.deliver in examples/waiting.
//
// It is the approval that waits for days: the money is held through all
// of it. The release names the hold it gives back, as in PlaceOrder: a reset can
// then never keep a hold that is gone and pay it out.
func Expense(s *Shop) workflow.Flow[Report, string] {
	hold := service(s, "budget.hold", func(r Report, _ int) string { return "hold-" + r.ID })
	release := service(s, "budget.release", func(Held, int) bool { return true })
	pay := service(s, "payroll.reimburse", func(Held, int) bool { return true })
	return workflow.Define("expense.approve", func(ctx workflow.Ctx, r Report) (string, error) {
		id, err := workflow.Do(ctx, "hold", hold, r, inTime)
		if err != nil {
			return "", err
		}
		holding, _ := workflow.LastCall(ctx)
		held := Held{Report: r.ID, Hold: id}
		if _, err := workflow.Do(ctx, "ask-manager", s.mail(), Mail{To: r.Manager, Template: "approve"}, inTime); err != nil {
			return "", err
		}
		d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			if _, err := workflow.Do(ctx, "escalate", s.mail(), Mail{To: r.Director, Template: "approve"}, inTime); err != nil {
				return "", err
			}
			d, err = workflow.Wait(ctx, "approval-2", Approval, workflow.Timeout(24*time.Hour))
		}
		if err != nil && !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		if d.Approved {
			_, err := workflow.Do(ctx, "pay", pay, held, inTime)
			return "paid, approved by " + d.By, err
		}
		no := "rejected by " + d.By
		if err != nil { // nobody answered in 72 hours
			no = "expired"
		}
		_, err = workflow.Do(workflow.Compensating(ctx, holding), "release", release, held, inTime, owed)
		return no, err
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
		if _, err := workflow.Do(ctx, "welcome", s.mail(), Mail{To: u.Email, Template: "welcome"}, inTime); err != nil {
			return false, err
		}
		if err := workflow.Sleep(ctx, "trial", 30*24*time.Hour); err != nil {
			return false, err
		}
		has, err := workflow.Run(ctx, "paid", func(ctx context.Context) (bool, error) { return paid(ctx, u.Account) }, workflow.ReadOnly(), inTime)
		if err != nil || has {
			return false, err
		}
		_, err = workflow.Do(ctx, "nudge", s.mail(), Mail{To: u.Email, Template: "trial-ended"}, inTime)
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
			answer, err := workflow.Wait(ctx, "answer", Reply, workflow.SinceReached()) // no second answer to the question before, if it came before this one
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

// transitions is the whole machine: what each event does in each state. An
// event that is not listed means nothing there.
var transitions = map[string]map[string]string{
	"open":             {"assign": "assigned"},
	"assigned":         {"reply": "waiting-customer", "resolve": "resolved"},
	"waiting-customer": {"customer-reply": "assigned", "timeout": "closed"},
	"resolved":         {"customer-reply": "assigned", "timeout": "closed"},
}

// patience is how long a state waits for its next event before the event
// "timeout"; a state that is not here waits for ever.
var patience = map[string]time.Duration{
	"waiting-customer": 7 * 24 * time.Hour,
	"resolved":         14 * 24 * time.Hour,
}

// notices are the letters to the customer: the template for each state that
// sends one when a ticket enters it.
var notices = map[string]string{"waiting-customer": "we-replied", "resolved": "is-it-solved"}

// A ticket enters one state many times, so each request to the world outside
// has the move's own number: without it two of them would be one.
type (
	enterInput struct {
		Ticket string `json:"ticket"`
		Move   int    `json:"move"`
		State  string `json:"state"`
		By     string `json:"by"`
	}
	noticeInput struct {
		Ticket   string `json:"ticket"`
		Move     int    `json:"move"`
		Template string `json:"template"`
	}
)

// Ticket is a state machine as a loop: a table, a wait and a move. It
// lives for months, so every perGeneration events it continues as new, which
// keeps its history short.
func Ticket(s *Shop, perGeneration int) workflow.Flow[TicketState, TicketState] {
	enter := service(s, "tickets.enter", func(enterInput, int) bool { return true })
	notify := service(s, "tickets.notify", func(noticeInput, int) bool { return true })
	self := workflow.Ref[TicketState, TicketState]("ticket")
	return workflow.Define("ticket", func(ctx workflow.Ctx, t TicketState) (TicketState, error) {
		for n := 0; t.State != "closed"; n++ {
			if n == perGeneration {
				return t, self.ContinueAsNew(ctx, t)
			}
			if err := workflow.Progress(ctx, t); err != nil {
				return t, err
			}
			ev, err := workflow.Wait(ctx, "event", TicketEvents, workflow.Timeout(patience[t.State]))
			if errors.Is(err, workflow.ErrTimeout) {
				ev = TicketEvent{Name: "timeout"}
			} else if err != nil {
				return t, err
			}
			next, ok := transitions[t.State][ev.Name]
			if !ok {
				continue // it means nothing in this state
			}
			if _, err := workflow.Do(ctx, "enter", enter, enterInput{Ticket: t.ID, Move: t.Moves, State: next, By: ev.By}, inTime); err != nil {
				return t, err
			}
			if letter := notices[next]; letter != "" {
				if _, err := workflow.Do(ctx, "notify", notify, noticeInput{Ticket: t.ID, Move: t.Moves, Template: letter}, inTime); err != nil {
					return t, err
				}
			}
			t.State, t.Moves = next, t.Moves+1
		}
		return t, nil
	}, workflow.Accepts(TicketEvents))
}
