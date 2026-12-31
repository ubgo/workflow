package cronext_test

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/x/cronext"
)

func ExampleParseExtended() {
	s, err := cronext.ParseExtended("0 18 L * *")
	if err != nil {
		fmt.Println(err)
		return
	}
	from := time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
	fmt.Println(s.Next(from, time.UTC).Format("2006-01-02 15:04"))
	// Output: 2027-02-28 18:00
}

func ExampleParseSeconds() {
	s, err := cronext.ParseSeconds("*/20 * * * * *")
	if err != nil {
		fmt.Println(err)
		return
	}
	from := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	fmt.Println(s.Next(from, time.UTC).Format("15:04:05"))
	// Output: 09:00:20
}

// Ten reports written alike do not all start at minute 0, and what Hash returns
// is an expression that a workflow.Schedule takes.
func ExampleHash() {
	expr, err := cronext.Hash("H 3 * * *", "nightly-report")
	if err != nil {
		fmt.Println(err)
		return
	}
	_, err = cron.Parse(expr)
	fmt.Println(err)
	again, _ := cronext.Hash("H 3 * * *", "nightly-report")
	fmt.Println(again == expr)
	// Output:
	// <nil>
	// true
}
