package cron_test

import (
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow/cron"
)

// The night the clock goes forward in Berlin has no 02:30. The job still runs
// once, at the first moment after the gap.
func ExampleParse() {
	berlin, err := cron.LoadZone("Europe/Berlin")
	if err != nil {
		log.Fatal(err)
	}
	nightly, err := cron.Parse("30 2 * * *")
	if err != nil {
		log.Fatal(err)
	}
	at := time.Date(2027, 3, 27, 0, 0, 0, 0, berlin)
	for range 3 {
		at = nightly.Next(at, berlin)
		fmt.Println(at.Format("Mon 2 Jan 15:04 MST"))
	}

	_, err = cron.Parse("30 25 * * *")
	var bad *cron.ParseError
	fmt.Println(errors.As(err, &bad) && bad.Field == "hour")
	// Output:
	// Sat 27 Mar 02:30 CET
	// Sun 28 Mar 03:00 CEST
	// Mon 29 Mar 02:30 CEST
	// true
}

// Say how often, and get the expression.
func ExampleBuilder() {
	expr, err := cron.DailyAt("9:00").Weekdays().Expr()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(expr)

	_, err = cron.EveryMinutes(7).Expr() // 60 is not a multiple of 7
	fmt.Println(errors.Is(err, cron.ErrBuilder))
	// Output:
	// 0 9 * * 1-5
	// true
}

// An expression in words, for a settings page.
func ExampleDescribe() {
	for _, expr := range []string{"0 9 * * MON-FRI", "*/15 * * * *"} {
		text, err := cron.Describe(expr)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(text)
	}
	// Output:
	// At 09:00, Monday through Friday
	// Every 15 minutes
}
