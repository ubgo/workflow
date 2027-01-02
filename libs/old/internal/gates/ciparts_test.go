package gates

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"testing"
)

// partOf is one part of a task in a list of jobs, as in test:store PART=2/5.
var partOf = regexp.MustCompile(`(test(?::\w+)?) PART=(\d+)/(\d+)`)

// A suite that the tests on GitHub play in parts is played whole: each part 1/n to n/n has
// one job, and all of them say the same n.
func TestEveryPartOfASuiteHasAJob(t *testing.T) {
	b, err := os.ReadFile(".github/workflows/test.yml")
	if err != nil {
		t.Fatal(err)
	}
	jobs, parts := map[string]int{}, map[string]int{}
	for _, m := range partOf.FindAllStringSubmatch(string(b), -1) {
		n, err := strconv.Atoi(m[3])
		if err != nil {
			t.Fatal(err)
		}
		if parts[m[1]] != 0 && parts[m[1]] != n {
			t.Errorf("%s is cut into %d parts and into %d", m[1], parts[m[1]], n)
		}
		parts[m[1]] = n
		jobs[m[1]+" "+m[2]]++
	}
	if len(parts) == 0 {
		t.Fatal("no suite in parts found: the gate looks at nothing")
	}
	for task, n := range parts {
		for i := 1; i <= n; i++ {
			if got := jobs[fmt.Sprintf("%s %d", task, i)]; got != 1 {
				t.Errorf("%s PART=%d/%d has %d jobs, want one", task, i, n, got)
			}
		}
	}
}

// The full run on GitHub starts every part of task check, which one job alone would play too
// long, and the suites beside it.
func TestTheFullRunHasEveryTask(t *testing.T) {
	b, err := os.ReadFile(".github/workflows/test.yml")
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range []string{
		"check:rest", "test PART=1/", "test:undo PART=1/", "test:store PART=1/", "test:lives", "test:words PART=1/", "test:money PART=1/", "test:plans PART=1/", "test:measure", "test:onsql PART=1/", "sqlite:drivers",
	} {
		if !regexp.MustCompile(`(task |')` + regexp.QuoteMeta(task) + `(\d|'|\n)`).Match(b) {
			t.Errorf("no job runs task %s", task)
		}
	}
}
