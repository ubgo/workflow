package workflowvet

import (
	"os"
	"strings"
	"testing"
)

// TestUnreadableDefine: what the check cannot read of a flow, it says.
func TestUnreadableDefine(t *testing.T) {
	for want, s := range map[string]string{
		"cannot read this flow's name": `
var name = "f"
var F = workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) { return "", nil })`,
		"cannot read the option opts, here and wherever it is used": `
var opts []workflow.DefineOption
func init() { opts = append(opts, workflow.Version(2)) }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, opts...)`,
		"cannot read what usual returns, here and wherever it is used": `
func usual() workflow.DefineOption { return workflow.Version(2) }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, usual())`,
		"cannot read this version": `
var two = 2
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, workflow.Version(two))`,
	} {
		if got := advice(t, s); !strings.Contains(got, want) {
			t.Errorf("want %q, got %q", want, got)
		}
	}
}

// TestSharedOption: an option in a variable that is set once is read as if it stood in the Define.
// Each of these holds a JobRetry, and the body makes a saved call, which the check says only when
// it has read the option.
func TestSharedOption(t *testing.T) {
	const body = `func(ctx workflow.Ctx, in string) (string, error) { return in, workflow.Sleep(ctx, "night", time.Hour) }`
	for name, s := range map[string]string{
		"a variable of the package": `
var again = workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})
var F = workflow.Define("f", ` + body + `, again)`,
		"a variable of a function": `
func flows() workflow.Flow[string, string] {
	again := workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})
	return workflow.Define("f", ` + body + `, again)
}`,
		"a slice": `
var usual = []workflow.DefineOption{workflow.Version(1), workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})}
var F = workflow.Define("f", ` + body + `, usual...)`,
		"a slice and one more": `
var usual = []workflow.DefineOption{workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})}
var F = workflow.Define("f", ` + body + `, append(usual, workflow.Version(1))...)`,
		"a variable with a variable": `
var again = workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})
var usual = []workflow.DefineOption{again}
var F = workflow.Define("f", ` + body + `, usual...)`,
	} {
		if got := advice(t, s); !strings.Contains(got, "flow f has JobRetry and makes a saved call") || strings.Contains(got, "cannot read") {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// TestChangedOption: what is changed after it was set, or given to code that may change it, is not
// read, and the check says so once for all the flows that use it.
func TestChangedOption(t *testing.T) {
	const two = `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, usual...)
var G = workflow.Define("g", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, usual...)`
	for name, change := range map[string]string{
		"set again":     `func init() { usual = nil }`,
		"one of it set": `func init() { usual[0] = workflow.Version(2) }`,
		"handed on":     `func set(o []workflow.DefineOption) { o[0] = workflow.Version(2) }; func init() { set(usual) }`,
		"a second name": `func init() { o := usual; o[0] = workflow.Version(2) }`,
	} {
		for kind, decl := range map[string]string{
			"a slice":           "\nvar usual = []workflow.DefineOption{workflow.Version(1)}\n",
			"a slice by a name": "\ntype named []workflow.DefineOption\nvar usual = named{workflow.Version(1)}\n",
		} {
			got := advice(t, decl+change+two)
			if strings.Count(got, "cannot read") != 1 || !strings.Contains(got, "the option usual") {
				t.Errorf("%s, %s: %q", name, kind, got)
			}
		}
	}
}

// TestOptionKnownByItsType: a Retry, a Timeout and a Queue hold no version and no signal, wherever
// they come from, so the check is silent about them.
func TestOptionKnownByItsType(t *testing.T) {
	got := advice(t, `
type settings struct {
	retry workflow.RetryOption
	limit workflow.TimeoutOption
	queue workflow.QueueOption
}

func flows(s settings) workflow.Flow[string, string] {
	return workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "ask", func(context.Context) (string, error) { return in, nil })
	}, s.retry, s.limit, s.queue)
}`)
	if got != "" {
		t.Error(got)
	}
}

// TestCallsInAHelperPackage: a flow's calls may sit in a package without a flow.
func TestCallsInAHelperPackage(t *testing.T) {
	r := newRelease(t)
	put := func(field string) string {
		r.write("app.go", `package app

import (
	"github.com/ubgo/workflow"
	"example.com/app/steps"
)

var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	return steps.Charge(ctx, in)
})
`)
		if err := os.MkdirAll(r.dir+"/steps", 0o755); err != nil {
			t.Fatal(err)
		}
		r.write("steps/steps.go", `package steps

import (
	"context"
	"github.com/ubgo/workflow"
)

type R struct { `+field+` string }

type act struct{}

func (act) Name() string { return "charge" }
func (act) Run(context.Context, string) (R, error) { return R{}, nil }

func Charge(ctx workflow.Ctx, in string) (string, error) {
	r, err := workflow.Do(ctx, "charge", act{}, in)
	return r.`+field+`, err
}
`)
		found, err := Check(Options{Dir: r.dir, Env: alone(), Update: true}, "./...")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, f := range found {
			out = append(out, f.String())
		}
		return strings.Join(out, "\n")
	}
	if got := put("Ref"); got != "" {
		t.Fatal(got)
	}
	if got := put("Reference"); !strings.Contains(got, "func Charge result charge") {
		t.Fatal("the saved result of a call in a helper package was renamed and the check is silent")
	}
}

// TestAdviceBehindHelpers: a decision or a call one function away is seen, and
// what only looks like one is not.
func TestAdviceBehindHelpers(t *testing.T) {
	for name, s := range map[string]string{
		"time behind a helper": `
func isLate() bool { return time.Now().Hour() > 17 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	if isLate() { return workflow.Do(ctx, "a", act[string, string]{}, in) }
	return workflow.Do(ctx, "b", act[string, string]{}, in)
})`,
		"package variable that is a struct": `
var cfg struct{ Fast bool }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	if cfg.Fast { return workflow.Do(ctx, "a", act[string, string]{}, in) }
	return workflow.Do(ctx, "b", act[string, string]{}, in)
})`,
		"map range with the call in a helper": `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	for k := range in { if err := one(ctx, k); err != nil { return "", err } }
	return "", nil
})`,
		"go statement with a helper": `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	go one(ctx, in)
	return "", nil
})`,
		"range over maps.Keys": `
func keys(m map[string]int) func(func(string) bool) { return func(y func(string) bool) { for k := range m { if !y(k) { return } } } }
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	for k := range keys(in) { if _, err := workflow.Do(ctx, "a", act[string, string]{}, k); err != nil { return "", err } }
	return "", nil
})`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := advice(t, s); got == "" {
				t.Error("silent")
			} else {
				t.Log(got)
			}
		})
	}
}

func TestNoAdviceBehindHelpers(t *testing.T) {
	if got := advice(t, `
type conf struct{ Name string }
var sig = workflow.NewSignal[int]("go")
var a = act[string, string]{}
func label(in string) string { return in + "!" }
func listed(m map[string]int) func(func(string) bool) {
	return func(y func(string) bool) {
		var ks []string
		for k := range m { ks = append(ks, k) }
		for _, k := range ks { if !y(k) { return } }
	}
}
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	c := conf{Name: "x"}
	for k := range listed(in) { if _, err := workflow.Do(ctx, "a", a, label(k)+c.Name); err != nil { return "", err } }
	_, err := workflow.Wait(ctx, "w", sig)
	return "", err
}, workflow.Accepts(sig))`); got != "" {
		t.Error(got)
	}
}

// TestAdviceOutOfSight: a rule broken one function away, in a goroutine another
// call starts, through a function kept as a value or in a field.
func TestAdviceOutOfSight(t *testing.T) {
	const one = `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
`
	for name, s := range map[string]string{
		"go literal, call in a helper": one + `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	go func() { _ = one(ctx, in) }()
	return "", nil
})`,
		"branch literal, outer ctx to helper": one + `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	u := workflow.Go(ctx, func(c workflow.Ctx) (string, error) { return "", one(ctx, in) })
	return u.Get(ctx)
})`,
		"WaitGroup.Go": `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = workflow.Do(ctx, "a", act[string, string]{}, in) })
	wg.Wait()
	return "", nil
})`,
		"lock held over a call": `
var mu sync.Mutex
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	mu.Lock()
	s, err := workflow.Do(ctx, "a", act[string, string]{}, in)
	mu.Unlock()
	return s, err
})`,
		"time.Now as value": `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	now := time.Now
	if now().Hour() > 3 { return "", nil }
	return workflow.Do(ctx, "a", act[string, string]{}, in)
})`,
		"embedded ctx kept in struct var": `
type h struct { workflow.Ctx }
var keep h
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	keep = h{ctx}
	return "", nil
})`,
		"defer closure with ctx side effect": `
func notify(ctx context.Context) {}
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	defer func() { notify(ctx) }()
	return workflow.Do(ctx, "a", act[string, string]{}, in)
})`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := adviceOn(t, s); got == "" {
				t.Error("silent")
			}
		})
	}
}
