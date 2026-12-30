// Command workflowvet sends reminders, in the order of the names. Its tests run
// the tool of the same name on it and on the programs in testdata, which it has
// something to say about. It is the code of docs/start/workflowvet.md.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

func remind(w io.Writer, clk clock.Clock) workflow.Flow[map[string]int, string] {
	send := func(_ context.Context, mail string) (string, error) {
		_, err := fmt.Fprintln(w, mail)
		return mail, err
	}
	// snippet:flow
	return workflow.Define("remind", func(ctx workflow.Ctx, bills map[string]int) (string, error) {
		day, err := workflow.Run(ctx, "day", func(context.Context) (string, error) {
			return clk.Now().Weekday().String(), nil // asked once, then saved
		})
		if err != nil {
			return "", err
		}
		if day == time.Friday.String() {
			return "not on a Friday", nil
		}
		for _, who := range slices.Sorted(maps.Keys(bills)) {
			_, err := workflow.Run(ctx, "mail-"+who, func(ctx context.Context) (string, error) {
				return send(ctx, fmt.Sprintf("%s: please pay %d EUR", who, bills[who]))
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
}

func run(ctx context.Context, w io.Writer) error {
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, remind(w, clk), map[string]int{"bob": 15, "alice": 40}, workflow.Clock(clk))
	fmt.Fprintln(w, out)
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
