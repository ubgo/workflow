package reference

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ubgo/workflow"
)

// inTime is for each request to the world outside: a try with no answer after
// thirty seconds has failed. Without it a service that hangs keeps the worker's
// slot for ever.
var inTime = workflow.Timeout(30 * time.Second)

// Shop is the world outside: it answers every request, gives a repeated
// idempotency key its first answer, and remembers what it did.
type Shop struct {
	mu      sync.Mutex
	answers map[string]any
	Done    []string // what it did, in order
	Refuse  map[string]error
}

// NewShop returns a shop where everything works.
func NewShop() *Shop { return &Shop{answers: map[string]any{}, Refuse: map[string]error{}} }

// Service is one of the shop's services, as an action: it sends its CallKey,
// so a request that is repeated is done once.
type Service[In, Out any] struct {
	name string
	shop *Shop
	do   func(in In, n int) Out
}

// Name implements workflow.Action.
func (s Service[In, Out]) Name() string { return s.name }

// Keyed implements workflow.Keyed.
func (s Service[In, Out]) Keyed() bool { return true }

// Run implements workflow.Action.
func (s Service[In, Out]) Run(ctx context.Context, in In) (Out, error) {
	var zero Out
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return zero, errors.New(s.name + ": called outside a flow, so there is no key")
	}
	s.shop.mu.Lock()
	defer s.shop.mu.Unlock()
	if a, ok := s.shop.answers[key]; ok {
		return a.(Out), nil
	}
	if err := s.shop.Refuse[s.name]; err != nil {
		return zero, err
	}
	out := s.do(in, len(s.shop.Done)+1)
	s.shop.Done = append(s.shop.Done, fmt.Sprintf("%s %v", s.name, in))
	s.shop.answers[key] = out
	return out, nil
}

func service[In, Out any](shop *Shop, name string, do func(in In, n int) Out) Service[In, Out] {
	return Service[In, Out]{name: name, shop: shop, do: do}
}

// Mail is a message to one person.
type Mail struct {
	To       string `json:"to"`
	Template string `json:"template"`
}

func (s *Shop) mail() Service[Mail, string] {
	return service(s, "mail.send", func(_ Mail, n int) string { return fmt.Sprintf("m_%d", n) })
}
