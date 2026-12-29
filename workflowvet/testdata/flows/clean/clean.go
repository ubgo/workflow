// Package clean holds flows the check has nothing to say about.
package clean

import (
	"context"
	"log"
	"time"

	"github.com/ubgo/workflow"
)

type Mail struct{ To string }

type send struct{}

func (send) Name() string                              { return "send" }
func (send) Run(context.Context, Mail) (string, error) { return "", nil }

const batch = 10

var paid = workflow.NewSignal[string]("paid")

var Remind = workflow.Define("remind", func(ctx workflow.Ctx, people []string) (int, error) {
	for i, p := range people {
		if i == batch {
			break
		}
		if _, err := workflow.Do(ctx, "mail", send{}, Mail{To: p}, workflow.Timeout(time.Minute)); err != nil {
			return i, err
		}
	}
	_, err := workflow.Wait(ctx, "paid", paid, workflow.Timeout(48*time.Hour))
	return len(people), err
}, workflow.Accepts(paid))

// A plain job makes no saved call, so it never pauses and its defers run once.
var Report = workflow.Define("report", func(ctx workflow.Ctx, day string) (string, error) {
	defer log.Println("report done")
	return "report of " + day, nil
})
