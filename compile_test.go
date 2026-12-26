package workflow_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// Wrong programs do not build. Each folder of testdata/compile is one small
// program, built by the real compiler, and its message must say why.
func TestWrongProgramsDoNotCompile(t *testing.T) {
	cases := map[string]string{
		"good":                   "",
		"bad-accepts-flow":       "does not implement workflow.Named (missing method payloadType)",
		"bad-continue-input":     `cannot use "state" (untyped string constant) as int value`,
		"bad-derived-ctx":        "context.Context does not implement workflow.Ctx (missing method flowScope)",
		"bad-do-input":           "type int of in does not match inferred type string for In",
		"bad-do-result":          "value of type string) as int value",
		"bad-fake-ctx":           "myCtx does not implement workflow.Ctx (unexported method flowScope)",
		"bad-http-ctx":           "cannot use r.Context() (value of interface type context.Context) as workflow.Ctx value in argument to workflow.Run",
		"bad-in-action":          "context.Context does not implement workflow.Ctx (missing method flowScope)",
		"bad-limit-key":          "value of type func(t Ticket) string) as func(int) string value",
		"bad-outside-definition": "outsideDef does not implement workflow.Definition (missing method definition)",
		"bad-outside-host":       "host does not implement workflow.Host (wrong type for method Sealed)",
		"bad-plain-ctx":          "context.Context does not implement workflow.Ctx (missing method flowScope)",
		"bad-queue-on-do":        "workflow.QueueOption does not implement workflow.CallOption (missing method callOpt)",
		"bad-readonly-on-call":   "workflow.CallOption does not implement workflow.ChildOption (missing method childOpt)",
		"bad-retry-on-call":      "workflow.RetryOption does not implement workflow.ChildOption (missing method childOpt)",
		"bad-send-type":          "as Decision value in argument to workflow.Send",
		"bad-status":             "mismatched types workflow.RunStatus and string",
		"bad-wait-type":          "value of struct type Decision) as bool value",
	}
	entries, err := os.ReadDir("testdata/compile")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(cases) {
		t.Fatalf("%d programs on disk, %d in the table", len(entries), len(cases))
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, err := exec.Command("go", "build", "-o", os.DevNull, "./testdata/compile/"+name).CombinedOutput()
			switch {
			case want == "" && err != nil:
				t.Fatalf("a right program did not build:\n%s", out)
			case want != "" && err == nil:
				t.Fatal("a wrong program built")
			case !strings.Contains(string(out), want):
				t.Fatalf("the compiler said:\n%s\nwant %q", out, want)
			}
		})
	}
}
