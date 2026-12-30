// Command friday is the flow of the page as it was first written. It compiles.
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

func send(_ context.Context, mail string) (string, error) { return mail, nil }

// snippet:flow
var Remind = workflow.Define("remind", func(ctx workflow.Ctx, bills map[string]int) (string, error) {
	defer fmt.Println("reminders sent") // printed at each pause too
	if time.Now().Weekday() == time.Friday {
		return "not on a Friday", nil
	}
	for who, euros := range bills {
		_, err := workflow.Run(ctx, "mail-"+who, func(ctx context.Context) (string, error) {
			return send(ctx, fmt.Sprintf("%s: please pay %d EUR", who, euros))
		})
		if err != nil {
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
