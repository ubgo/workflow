// Package clean holds flows the check has nothing to say about.
package clean

import (
	"context"
	"log"
	"log/slog"
	"net/smtp"
	"os"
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

// What a flow's defers may do: say what failed, and give back what it took. A
// pause is neither a panic nor an error, so the first four never speak on one.
var Careful = workflow.Define("careful", func(ctx workflow.Ctx, path string) (out string, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("recovered: %v", r)
			tell(ctx, r)
		}
	}()
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		log.Print(r)
	}()
	defer func() {
		if err != nil && path != "" {
			slog.Error("careful failed", "err", err)
		}
	}()
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()
	var c smtp.Client
	defer c.Close()
	defer c.Quit()
	act := func(context.Context) (string, error) {
		defer log.Println("one try is over")
		return "x", nil
	}
	func() {
		defer log.Println("read")
	}()
	return workflow.Run(ctx, "act", act)
})

func tell(context.Context, any) {}
