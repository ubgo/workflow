package clock_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow/clock"
)

// A fake clock stands still. Its timers fire when it is moved past them.
func ExampleFake() {
	c := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	timer := c.NewTimer(48 * time.Hour)

	c.Advance(47 * time.Hour)
	fmt.Println("waiting:", c.Pending())

	c.Advance(time.Hour)
	fmt.Println("fired at", (<-timer.C()).Format(time.DateTime))
	fmt.Println("waiting:", c.Pending())
	// Output:
	// waiting: 1
	// fired at 2027-01-06 09:00:00
	// waiting: 0
}

// The code under test waits in a goroutine of its own. BlockUntil returns when
// that goroutine has made its timer, so the clock is not moved too early.
func ExampleFake_BlockUntil() {
	c := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	reminded := make(chan string)
	go func() {
		<-c.NewTimer(time.Hour).C()
		reminded <- "alice, your tea is ready"
	}()

	if err := c.BlockUntil(context.Background(), 1); err != nil {
		log.Fatal(err)
	}
	c.Advance(time.Hour)
	fmt.Println(<-reminded)
	// Output: alice, your tea is ready
}
