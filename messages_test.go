package workflow_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// The texts and names a person reads first.

// The error for a secret says which type holds it, and in which field.
func TestSecretErrorNamesTheField(t *testing.T) {
	type inner struct{ Token apiToken }
	type outer struct{ In []inner }
	for want, v := range map[string]any{
		"saved: a workflow_test.inner holds one in Token: ":         inner{"x"},
		"saved: a workflow_test.outer holds one in In[0].Token: ":   outer{[]inner{{"x"}}},
		"saved: a []workflow_test.inner holds one in [0].Token: ":   []inner{{"x"}},
		"saved: a workflow_test.apiToken is one: pass a reference ": apiToken("x"),
	} {
		_, err := workflow.RunInline(bg, workflow.Define("f", func(workflow.Ctx, any) (string, error) { return "", nil }), v)
		if !errors.Is(err, workflow.ErrSecret) || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want %q", err, want)
		}
	}
}
