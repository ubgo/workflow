package advice

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"log/slog"
	"math/rand"
	"net/http"
	"net/smtp"
	"os"
	"os/exec"
	"sync"
	"time"

	"example.com/sdk/sync/errgroup"
	"github.com/ubgo/workflow"
)

type act struct{}

func (act) Name() string                                { return "act" }
func (act) Run(context.Context, string) (string, error) { return "", nil }

var limit = 3
var keep workflow.Ctx // want "a workflow.Ctx in a package variable"

type holder struct {
	ctx workflow.Ctx // want "a workflow.Ctx in a struct field"
}

type wrapper struct{ workflow.Ctx }

func notify(context.Context) {}

func post(context.Context) error { return nil }

func one(context.Context) (int, error) { return int(time.Now().Unix()), nil }

func decisions(ctx workflow.Ctx, in map[string]string) (string, error) {
	if time.Now().Hour() > 12 { // want "a flow body reads the time"
		_ = rand.Intn(3) // want "a flow body reads a random value"
	}
	if os.Getenv("X") != "" || limit > 2 { // want "reads an environment variable" "reads the package variable limit"
		limit = 4
	}
	for k := range in { // want "ranging over a map"
		_, _ = workflow.Do(ctx, "send", act{}, k)
	}
	n := 0
	for range in {
		n++
	}
	_, err := workflow.Run(ctx, "now", func(context.Context) (int, error) { return rand.Intn(time.Now().Second() + 1), nil })
	return fmt.Sprint(n), err
}

func goroutines(ctx workflow.Ctx, _ string) (string, error) {
	go func() {
		_, _ = workflow.Run(ctx, "a", one) // want "a saved call in a go statement"
	}()
	go workflow.Run(ctx, "b", one) // want "a saved call in a go statement"
	var g errgroup.Group
	g.Go(func() error {
		_, err := workflow.Run(ctx, "c", one) // want "a saved call in an errgroup"
		return err
	})
	f := workflow.Go(ctx, func(c workflow.Ctx) (int, error) {
		if _, err := workflow.Run(c, "d", one); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "e", one) // want "a Go branch uses the Ctx of the flow around it"
	})
	_, err := f.Get(ctx)
	return "", err
}

func defers(ctx workflow.Ctx, _ string) (string, error) {
	defer notify(ctx) // want "a side effect in a defer"
	defer func() {
		notify(ctx) // want "a side effect in a defer"
		_, _ = workflow.Run(ctx, "bye", one)
		log.Println("bye") // want "a side effect in a defer"
		slog.Info("bye")   // want "a side effect in a defer"
		fmt.Println("bye") // want "a side effect in a defer"
	}()
	defer http.Get("https://example.com")      // want "a side effect in a defer"
	defer smtp.SendMail("", nil, "", nil, nil) // want "a side effect in a defer"
	defer func() {
		if err := post(ctx); err != nil { // want "a side effect in a defer"
			log.Print(err)
		} else {
			log.Print("posted") // want "a side effect in a defer"
		}
	}()
	defer new(http.Client).Do(nil)   // want "a side effect in a defer"
	defer new(sql.DB).Exec("DELETE") // want "a side effect in a defer"
	defer exec.Command("true").Run() // want "a side effect in a defer"
	defer new(sql.Tx).Rollback()
	defer os.Remove("scratch")
	defer http.Header{}.Get("X")
	var mu sync.Mutex
	mu.Lock() // want "mu stays locked if the run pauses"
	_, err := workflow.Run(ctx, "a", one)
	mu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
		return "", err
	}
	var other sync.Mutex
	other.Lock()
	other.Unlock()
	return "", err
}

func loops(ctx workflow.Ctx, items []string) (string, error) {
	for i, it := range items {
		_, _ = workflow.Do(ctx, fmt.Sprintf("send-%d", i), act{}, it) // want "built from i, a place in a list"
		_, _ = workflow.Do(ctx, "same", act{}, "x")                   // want "the input is the same every time"
		_, _ = workflow.Do(ctx, "right", act{}, it)
		_, _ = workflow.Run(ctx, "now-"+it, one)
	}
	for turn := 0; turn < 3; turn++ {
		_, _ = workflow.Do(ctx, fmt.Sprint("ask-", turn), act{}, fmt.Sprint(turn)) // want "built from the loop counter turn"
		_, _ = workflow.Run(ctx, fmt.Sprint("now-", turn), one)                    // a turn is a Run's only name
	}
	state := "a"
	for state != "z" {
		next, err := workflow.Do(ctx, "step", act{}, state)
		if err != nil {
			return "", err
		}
		state = next
	}
	return "", nil
}

var Job = workflow.Define("job", func(ctx workflow.Ctx, in string) (string, error) {
	_ = workflow.Event(ctx, "e", "fine")
	return workflow.Do(ctx, "a", act{}, in) // want "flow job has JobRetry and makes a saved call"
}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3}))

var unknownBody func(workflow.Ctx, int) (int, error)

// Hidden's body is in no function of this package.
var Hidden = workflow.Define("hidden", unknownBody) // want "cannot find the body"

type service struct{}

func (service) body(ctx workflow.Ctx, in int) (int, error) { return in, nil }

// Method's body is a method, which the check reads as it does a function.
var Method = workflow.Define("method", service{}.body)

// Max was the number of tries in v0.2.
var old = workflow.RetryPolicy{Max: 2} // want "sets Max and neither Attempts nor Until, so it is refused"

var _ = []workflow.DefineOption{
	workflow.JobRetry(old),
	workflow.Retry(workflow.RetryPolicy{Attempts: 0, Initial: 5}), // want "sets Initial and neither Attempts nor Until"
}

// A plain job: Retry is for its calls, and it has none.
var Mailer = workflow.Define("mailer", func(ctx workflow.Ctx, in string) (string, error) {
	notify(ctx)
	return in, ctx.Err()
}, workflow.Retry(workflow.RetryPolicy{Attempts: 3})) // want "flow mailer has Retry and makes no Do or Run"

// Retry does nothing for a child, and JobRetry would not either.
var Parent = workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Call(ctx, "child", Mailer, in)
}, workflow.Retry(workflow.RetryPolicy{Attempts: 3})) // want "nothing is retried: it is the policy of Do and Run only"

// A Timeout of the whole run may come while the refund is between two tries.
var Refunds = workflow.Define("refunds", func(ctx workflow.Ctx, in string) (string, error) {
	if _, err := workflow.Do(ctx, "charge", act{}, in); err != nil {
		return "", err
	}
	return "", giveBack(ctx, in)
}, workflow.Timeout(24*time.Hour)) // want "flow refunds gives work back and has a Timeout"

func giveBack(ctx workflow.Ctx, in string) error {
	c, _ := workflow.LastCall(ctx)
	_, err := workflow.Do(workflow.Compensating(ctx, c), "refund", act{}, in)
	return err
}

var shared = []workflow.DefineOption{workflow.Timeout(time.Hour)}

// The time in an option that flows share is read too.
var Shared = workflow.Define("shared", func(ctx workflow.Ctx, in string) (string, error) {
	return "", giveBack(ctx, in)
}, shared...) // want "flow shared gives work back and has a Timeout"

// A flow that gives nothing back may have a Timeout, and one that does may have none.
var (
	OnlyTime = workflow.Define("only-time", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "a", act{}, in)
	}, workflow.Timeout(time.Hour))
	OnlyBack = workflow.Define("only-back", func(ctx workflow.Ctx, in string) (string, error) { return "", giveBack(ctx, in) })
)
