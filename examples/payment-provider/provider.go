package main

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/ubgo/workflow/clock"
)

// provider stands for a payment company on the internet. It takes an
// idempotency key with each request, and it behaves like a real one also where
// that hurts.
type provider struct {
	w       io.Writer
	clk     clock.Clock
	saved   map[string]answer // by idempotency key
	charges []payment
	refunds []payment
	faults  []fault // what goes wrong with the next requests, one each
	closed  bool    // it refuses every refund
	blind   error   // its answer when it is asked for the refunds
}

// payment is a charge, or the refund of one.
type payment struct {
	ID        string
	Of        string // of a refund: the charge
	Order     string
	Reference string
	Cents     int64
	Status    string // of a charge: paid, pending, declined or refunded
}

// answer is what the provider keeps for a key.
type answer struct {
	at   time.Time
	body string
	id   string
	err  *apiError
}

// apiError is an answer that is not a success.
type apiError struct {
	Status     int
	Code       string
	RetryAfter time.Duration
	Replayed   bool // the saved answer of an earlier request, not a new try
}

func (e *apiError) Error() string {
	if e.Replayed {
		return fmt.Sprintf("%d %s (a saved answer)", e.Status, e.Code)
	}
	return fmt.Sprintf("%d %s", e.Status, e.Code)
}

const (
	codeDeclined        = "card_declined"
	codeKeyReused       = "key_used_with_another_body"
	codeAlreadyRefunded = "already_refunded"
	codeRefused         = "refund_refused"
)

type fault int

const (
	fine       fault = iota
	loseReply        // it does the work, and the answer never arrives
	failBefore       // a 500 before the work
	failAfter        // a 500 after the work
	busy             // a 429
)

// window is how long the provider remembers a key.
const window = 24 * time.Hour

type chargeParams struct {
	Order     string // your order id: a list of charges can be asked by it
	Reference string // your own text, given back with the charge
	Card      string
	Cents     int64
	Statement string // what the customer reads on the card statement
}

type refundParams struct {
	Charge string
}

func (p *provider) createCharge(key string, c chargeParams) (string, error) {
	return p.once(key, "charge", fmt.Sprintf("%+v", c), func() (string, *apiError) {
		status := "paid"
		switch c.Card {
		case "card_empty":
			status = "declined"
		case "bank_alice":
			status = "pending" // a bank transfer takes days
		}
		id := fmt.Sprintf("ch_%d", len(p.charges)+1)
		p.charges = append(p.charges, payment{ID: id, Order: c.Order, Reference: c.Reference, Cents: c.Cents, Status: status})
		if status == "declined" {
			return "", &apiError{Status: 402, Code: codeDeclined}
		}
		return id, nil
	})
}

func (p *provider) createRefund(key string, r refundParams) (string, error) {
	return p.once(key, "refund", fmt.Sprintf("%+v", r), func() (string, *apiError) {
		if p.closed {
			return "", &apiError{Status: 400, Code: codeRefused}
		}
		left := p.left(r.Charge)
		if left == 0 {
			return "", &apiError{Status: 400, Code: codeAlreadyRefunded}
		}
		id := fmt.Sprintf("re_%d", len(p.refunds)+1)
		p.refunds = append(p.refunds, payment{ID: id, Of: r.Charge, Cents: left})
		return id, nil
	})
}

// taken is how often the customer paid.
func (p *provider) taken() (n int) {
	for _, c := range p.charges {
		if c.Status != "declined" {
			n++
		}
	}
	return n
}

// chargesOf answers "which charges has this order?", the declined ones too.
func (p *provider) chargesOf(order string) (found []payment, err error) {
	for _, c := range p.charges {
		if c.Order == order {
			if p.left(c.ID) < c.Cents {
				c.Status = "refunded"
			}
			found = append(found, c)
		}
	}
	return found, nil
}

func (p *provider) refundsOf(charge string) (found []payment, err error) {
	for _, r := range p.refunds {
		if r.Of == charge {
			found = append(found, r)
		}
	}
	return found, p.blind
}

// left is what of a charge was not given back.
func (p *provider) left(charge string) (cents int64) {
	for _, c := range p.charges {
		if c.ID == charge {
			cents += c.Cents
		}
	}
	for _, r := range p.refunds {
		if r.Of == charge {
			cents -= r.Cents
		}
	}
	return cents
}

// once does the work of a key one time, and saves its answer, whatever it is.
func (p *provider) once(key, what, body string, work func() (string, *apiError)) (id string, err error) {
	defer func() {
		out := id
		if err != nil {
			out = err.Error()
		}
		fmt.Fprintf(p.w, "  provider: %s, key %s: %s\n", what, short(key), out)
	}()
	var f fault
	if len(p.faults) > 0 {
		f, p.faults = p.faults[0], p.faults[1:]
	}
	if f == busy {
		return "", &apiError{Status: 429, Code: "slow_down", RetryAfter: 30 * time.Second}
	}
	a, known := p.saved[key]
	known = known && key != "" && p.clk.Now().Sub(a.at) < window
	switch {
	case known && a.body != body:
		return "", &apiError{Status: 400, Code: codeKeyReused}
	case known && a.err != nil:
		again := *a.err
		again.Replayed = true
		a.err = &again
	case !known:
		a = answer{at: p.clk.Now(), body: body}
		if f != failBefore {
			a.id, a.err = work()
		}
		if f == failBefore || f == failAfter {
			a.id, a.err = "", &apiError{Status: 500, Code: "internal_error"}
		}
		p.saved[key] = a
	}
	if f == loseReply {
		return "", errors.New("the connection broke before the answer came")
	}
	if a.err != nil {
		return "", a.err
	}
	return a.id, nil
}

var longHash = regexp.MustCompile("^.*/|(~h.{4})[0-9a-f]*")

// short is a key for the eye: without the run's own id in front, and with four
// digits of its hash.
func short(key string) string {
	if key == "" {
		return "none"
	}
	return longHash.ReplaceAllString(key, "$1")
}
