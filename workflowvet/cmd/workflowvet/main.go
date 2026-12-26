// Command workflowvet checks the packages that define flows.
//
//	workflowvet [-types-update [-accept key,...]] [packages]
//
// It prints advice and errors, and exits 1 when there is an error, 2 when it
// could not check. -types-update writes each package's workflow.types.json,
// the snapshot of its payload types a release commits; it refuses a breaking
// change unless -accept names its key.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/ubgo/workflow/workflowvet"
)

func main() { os.Exit(run()) }

func run() int {
	update := flag.Bool("types-update", false, "write "+workflowvet.SnapshotFile+" for every package with a flow")
	accept := flag.String("accept", "", "keys of the breaking type changes to accept, separated by commas (\"report v2 in\")")
	flag.Parse()
	opt := workflowvet.Options{Update: *update}
	for _, k := range strings.Split(*accept, ",") {
		if k = strings.TrimSpace(k); k != "" {
			opt.Accept = append(opt.Accept, k)
		}
	}
	patterns := flag.Args()
	if len(patterns) == 0 {
		patterns = []string{"./..."}
	}
	findings, err := workflowvet.Check(opt, patterns...)
	code := 0
	for _, f := range findings {
		fmt.Println(f)
		if !f.Advice {
			code = 1
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "workflowvet:", err)
		return 2
	}
	return code
}
