// Package clean holds flows the check has nothing to say about.
package clean

import (
	"context"
	"encoding/json"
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

// Policies that retry, each in its own way.
var (
	thrice = workflow.RetryPolicy{Attempts: 3, Initial: time.Second}
	anHour = workflow.RetryPolicy{Initial: time.Second, Until: time.Hour}
	never  = workflow.RetryPolicy{}
)

func policy(n int) workflow.RetryPolicy {
	p := workflow.RetryPolicy{Initial: time.Second}
	p.Attempts = n
	return p
}

// The call that is retried may be in a helper, or where the check cannot see.
var Helped = workflow.Define("helped", func(ctx workflow.Ctx, in string) (string, error) { return inHelper(ctx, in) }, workflow.Retry(policy(2)))

func inHelper(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Run(ctx, "one", func(context.Context) (string, error) { return in, nil })
}

type step func(workflow.Ctx, string) (string, error)

func stepped(s step) workflow.Flow[string, string] {
	return workflow.Define("stepped", func(ctx workflow.Ctx, in string) (string, error) { return s(ctx, in) }, workflow.Retry(thrice))
}

type config struct{ Retry workflow.RetryPolicy }

func base() workflow.RetryPolicy { return workflow.RetryPolicy{Initial: time.Second, Max: time.Minute} }

func withTries(p workflow.RetryPolicy, n int) workflow.RetryPolicy { p.Attempts = n; return p }

// Finished has policies whose number of tries is set after the literal.
func Finished(b []byte, n int) []workflow.DefineOption {
	var c config
	c.Retry = workflow.RetryPolicy{Initial: time.Second}
	c.Retry.Attempts = n
	d := config{Retry: workflow.RetryPolicy{Initial: time.Second}}
	d.Retry.Attempts = n
	p := base()
	p.Attempts = n
	q := workflow.RetryPolicy{Initial: time.Second}
	_ = json.Unmarshal(b, &q)
	list := []workflow.RetryPolicy{{Initial: time.Second}}
	list[0].Attempts = n
	r := workflow.RetryPolicy{Initial: time.Second}
	r.Attempts++
	return []workflow.DefineOption{workflow.Retry(c.Retry), workflow.Retry(d.Retry), workflow.Retry(p), workflow.Retry(q), workflow.Retry(list[0]),
		workflow.Retry(r), workflow.Retry(withTries(workflow.RetryPolicy{Initial: time.Second}, n))}
}

type bag struct{ workflow.Ctx }

func (b bag) pay() (string, error) {
	return workflow.Run(b.Ctx, "pay", func(context.Context) (string, error) { return "", nil })
}

// Bagged keeps its Ctx in a receiver.
var Bagged = workflow.Define("bagged", func(ctx workflow.Ctx, _ string) (string, error) { return bag{ctx}.pay() }, workflow.Retry(thrice))

// Branched gives Go a function this check cannot read.
func Branched(s func(workflow.Ctx) (string, error)) workflow.Flow[string, string] {
	return workflow.Define("branched", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Go(ctx, s).Get(ctx) }, workflow.Retry(thrice))
}
