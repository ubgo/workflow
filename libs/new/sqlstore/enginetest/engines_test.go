package enginetest_test

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Without a Postgres its subtest is there, and skips: the output of go test -v says what did not run.
func TestEachSaysThatPostgresWasLeftOut(t *testing.T) {
	t.Setenv(enginetest.EnvPostgres, "")
	t.Setenv(enginetest.EnvNeedPostgres, "")
	var names, ran []string
	for _, e := range enginetest.Engines() {
		names = append(names, e.Name)
	}
	enginetest.Each(t, func(_ *testing.T, e enginetest.Engine) { ran = append(ran, e.Name) })
	if want := []string{"sqlite", "postgres"}; !slices.Equal(names, want) {
		t.Errorf("the engines are %q, want %q", names, want)
	}
	if want := []string{"sqlite"}; !slices.Equal(ran, want) {
		t.Errorf("without a Postgres the test ran on %q, want %q", ran, want)
	}
}
