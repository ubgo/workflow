// Command inline is the program of docs/concepts/inline.md: a release tool
// that asks before it switches, and goes on where it stopped.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

// snippet:step
// Step is one action of the release. It can rehearse itself. It needs no
// workflow.CallKey: to build or to switch to a version twice does no harm.
type Step struct {
	name string
	out  io.Writer
	do   func() error
}

func (s Step) Name() string    { return s.name }
func (s Step) CanDryRun() bool { return true }

func (s Step) Run(ctx context.Context, version string) (string, error) {
	if s.do != nil {
		if err := s.do(); err != nil {
			return "", err
		}
	}
	fmt.Fprintf(s.out, "%s %s: done\n", s.name, version)
	return "widgets:" + version, nil
}

func (s Step) DryRun(ctx context.Context, version string) (string, error) {
	fmt.Fprintf(s.out, "%s %s: would run\n", s.name, version)
	return "widgets:" + version, nil
}

// snippet:end

// snippet:flow
var Confirm = workflow.NewSignal[bool]("confirm")

func Release(build, swap Step) workflow.Flow[string, string] {
	return workflow.Define("release", func(ctx workflow.Ctx, version string) (string, error) {
		image, err := workflow.Do(ctx, "build", build, version)
		if err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "ask", "switch production to "+image+"?"); err != nil {
			return "", err
		}
		ok, err := workflow.Wait(ctx, "confirm", Confirm)
		if err != nil || !ok {
			return "kept the old version", err
		}
		_, err = workflow.Do(ctx, "switch", swap, version)
		return "production runs " + image, err
	}, workflow.Accepts(Confirm))
}

// snippet:end

// errNoAnswer ends the command with a code of its own: production is not switched, and
// nothing failed.
var errNoAnswer = errors.New("no answer yet: run the same command again to go on")

// tool is the command: release [-n] [-from call] version.
type tool struct {
	dir  string
	out  io.Writer
	flow workflow.Flow[string, string]
}

func (t tool) main(ctx context.Context, in io.Reader, args ...string) error {
	flags := flag.NewFlagSet("release", flag.ContinueOnError)
	rehearse := flags.Bool("n", false, "only say what would run")
	from := flags.String("from", "", "run again from this call")
	if err := flags.Parse(args); err != nil {
		return err
	}
	version := flags.Arg(0)

	// snippet:options
	opts := []workflow.InlineOption{workflow.Answers(prompt(in, t.out))}
	if *rehearse {
		opts = append(opts, workflow.DryRun())
	} else {
		opts = append(opts,
			workflow.Store(filestore.Dir(t.dir)),
			workflow.RunIDOf(workflow.RunID("release-"+version)))
	}
	if *from != "" {
		opts = append(opts, workflow.ResetFrom(*from))
	}
	result, err := workflow.RunInline(ctx, t.flow, version, opts...)
	// snippet:end

	// snippet:errors
	var stopped *workflow.RunError
	switch {
	case errors.Is(err, workflow.ErrWaiting):
		fmt.Fprintln(t.out) // the question has no line end
		return errNoAnswer
	case errors.As(err, &stopped) && stopped.FromCall():
		return fmt.Errorf("%w\nto try it again: release -from %s %s", err, stopped.Call, version)
	case err != nil:
		return err
	}
	fmt.Fprintln(t.out, result)
	// snippet:end
	return nil
}

// snippet:prompt
// prompt asks the person at the terminal. No line to read means no answer now.
func prompt(in io.Reader, out io.Writer) func(context.Context, workflow.Waiting) ([]byte, error) {
	lines := bufio.NewScanner(in)
	return func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		fmt.Fprint(out, w.Event, " (yes/no) ")
		if !lines.Scan() {
			return nil, workflow.ErrWaiting
		}
		return json.Marshal(strings.TrimSpace(lines.Text()) == "yes")
	}
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "inline")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	down := true // the load balancer, until bob repairs it
	t := tool{dir: dir, out: w, flow: Release(
		Step{name: "build", out: w},
		Step{name: "switch", out: w, do: func() error {
			if down {
				return errors.New("the load balancer does not answer")
			}
			return nil
		}},
	)}
	for _, c := range []struct {
		typed   string // what bob types at the prompt
		repairs bool
		args    []string
	}{
		{typed: "yes\n", args: []string{"-n", "1.4"}},
		{args: []string{"1.4"}}, // he closes the terminal at the question
		{typed: "yes\n", args: []string{"1.4"}},
		{args: []string{"1.4"}},
		{repairs: true, args: []string{"-from", "switch#0", "1.4"}},
		{args: []string{"1.4"}},
	} {
		down = down && !c.repairs
		fmt.Fprintln(w, "$ release", strings.Join(c.args, " "))
		in := io.TeeReader(strings.NewReader(c.typed), w)
		if err := t.main(ctx, in, c.args...); err != nil {
			fmt.Fprintln(w, err) // as main does
		}
	}
	return nil
}

func main() {
	ctx := context.Background()
	if len(os.Args) == 1 { // no version: play bob's day
		if err := run(ctx, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	// A tool of your own keeps its runs where nobody cleans up: with the folder a finished
	// release is forgotten, and done again.
	t := tool{dir: filepath.Join(os.TempDir(), "inline-runs"), out: os.Stdout,
		flow: Release(Step{name: "build", out: os.Stdout}, Step{name: "switch", out: os.Stdout})}
	if err := t.main(ctx, os.Stdin, os.Args[1:]...); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, errNoAnswer) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}
