package workflowvet_test

import (
	"fmt"
	"log"
	"os"

	"github.com/ubgo/workflow/workflowvet"
)

// A repository that runs its checks as a program of its own calls Check, and
// fails on what is not advice. Else run the command cmd/workflowvet.
func ExampleCheck() {
	findings, err := workflowvet.Check(workflowvet.Options{Dir: "."}, "./...")
	for _, f := range findings {
		fmt.Println(f) // file.go:12:3: advice: ...
	}
	if err != nil {
		log.Fatal(err) // a package that does not compile was not checked
	}
	for _, f := range findings {
		if !f.Advice {
			os.Exit(1)
		}
	}
}
