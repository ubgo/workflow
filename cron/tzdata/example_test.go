package tzdata_test

import (
	"fmt"

	"github.com/ubgo/workflow/cron"
	_ "github.com/ubgo/workflow/cron/tzdata" // in package main, once
)

// With the package imported, a zone is found in a container image that has no
// time zone files.
func Example() {
	berlin, err := cron.LoadZone("Europe/Berlin")
	fmt.Println(berlin, err)
	// Output: Europe/Berlin <nil>
}
