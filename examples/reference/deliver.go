package reference

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/ubgo/workflow"
)

// Delivery is one event on its way to a customer's endpoint.
type Delivery struct {
	EventID  string `json:"event_id"`
	Endpoint string `json:"endpoint"`
	Body     string `json:"body"`
}

// Answer is what the endpoint said. RetryAfter is its header of that name.
type Answer struct {
	Status     int
	RetryAfter time.Duration
}

// Deliver posts an event to an endpoint: a plain job, so all of it is one
// row with a number of tries. post sends key as its idempotency key; it is the
// same on every try, so an endpoint that remembers it takes the event once.
//
//   - A network error, a 5xx and a redirect are tried again, eight tries in all,
//     later each time.
//   - A 429 is not a failure: the job comes back when the endpoint asked for
//     it, a minute later at the earliest, and no try is spent. A job may do that
//     100 times. An endpoint that is busy for longer than those fails the run,
//     and an operator can reset it.
//   - A 408, a 409 and a 425 are no answer to the event: the endpoint may still be
//     at work on the try before. They are tried again like a 5xx.
//   - Any other 4xx is a no. The run fails at once.
//
// One endpoint gets four deliveries at a time, so a slow one does not hold the
// workers of the others. A delivery that waits for its next try lets the others
// through: one event the endpoint cannot take must not hold up the good ones.
func Deliver(post func(ctx context.Context, d Delivery, key string) (Answer, error)) workflow.Flow[Delivery, int] {
	return workflow.Define("webhook.deliver", func(ctx workflow.Ctx, d Delivery) (int, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return 0, errors.New("webhook.deliver: called outside a flow, so there is no key")
		}
		within, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		a, err := post(within, d, key)
		switch {
		case err != nil:
			return 0, err
		case a.Status == http.StatusTooManyRequests:
			return 0, workflow.Snooze(max(a.RetryAfter, time.Minute)) // an endpoint may forget the header
		case a.Status >= 400 && a.Status < 500 && !slices.Contains(notANo, a.Status):
			return 0, workflow.Permanent(fmt.Errorf("%s refused the event: %d", d.Endpoint, a.Status))
		case a.Status < 200 || a.Status >= 300:
			return 0, fmt.Errorf("%s answered %d", d.Endpoint, a.Status)
		}
		return a.Status, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 8, Initial: 10 * time.Second, Max: time.Hour, Jitter: 0.2})).
		LimitBy(4, func(d Delivery) string { return "endpoint:" + short(d.Endpoint) }, workflow.ReleaseWhileWaiting())
}

// notANo are the 4xx after which the event may have been taken all the same.
var notANo = []int{http.StatusRequestTimeout, http.StatusConflict, http.StatusTooEarly}

// short stands for a URL in a key: a key takes no "?" and no "&", and is shown in lists
// and errors, where a token in the URL must not be.
func short(url string) string {
	sum := sha256.Sum256([]byte(url))
	return hex.EncodeToString(sum[:16])
}

// StartDelivery starts it once per event and endpoint. The key is kept after
// the run ended, so an event that is published again next week gives
// workflow.ErrExists and the handle of the first delivery.
func StartDelivery(ctx context.Context, h workflow.Host, fl workflow.Flow[Delivery, int], d Delivery) (workflow.Handle[int], error) {
	return fl.Start(ctx, h, d, workflow.Key(d.EventID+":"+short(d.Endpoint)), workflow.KeepKey())
}
