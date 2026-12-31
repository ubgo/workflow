// Command friday is the flow of the page as it was first written. It compiles.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

// Mail sends a letter.
type Mail struct{}

func (Mail) Name() string { return "mail.send" }
func (Mail) Keyed() bool  { return true }

func (Mail) Run(ctx context.Context, text string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	return post(key, text)
}

// post stands for the request to the mail server.
func post(_, text string) (string, error) { return text, nil }

var mail Mail

// snippet:flow
var Remind = workflow.Define("remind", func(ctx workflow.Ctx, bills map[string]int) (string, error) {
	defer fmt.Println("reminders sent") // printed at each pause too
	if time.Now().Weekday() == time.Friday {
		return "not on a Friday", nil
	}
	for who, euros := range bills {
		if _, err := workflow.Do(ctx, "mail", mail, fmt.Sprintf("%s: please pay %d EUR", who, euros)); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pause", time.Hour); err != nil {
			return "", err
		}
	}
	return "sent", nil
})

// snippet:end

func main() { fmt.Println(Remind.Name()) }
