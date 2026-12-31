package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"
)

// The environment variables Run reads through Options.Getenv.
const (
	// EnvURL is the admin API's mount point, the default of --url.
	EnvURL = "WORKFLOW_ADMIN_URL"
	// EnvToken is a bearer token, the default of --token.
	EnvToken = "WORKFLOW_ADMIN_TOKEN"
	// EnvHeader is one extra header, "Name: value", added before any
	// --header flag.
	EnvHeader = "WORKFLOW_ADMIN_HEADER"
)

// The exit codes Run returns.
const (
	ExitOK    = 0 // the command did what it was asked
	ExitError = 1 // the API refused or failed, or health is not ok
	ExitUsage = 2 // the command line is wrong
)

// DefaultTimeout bounds one HTTP request when Options.HTTPClient is nil.
const DefaultTimeout = 30 * time.Second

// Options are what Run takes from the process around it, so an app can
// embed the CLI and a test can drive it without a real terminal, network
// or clock.
type Options struct {
	// Stdout gets results; Stderr gets errors and usage. Nil discards.
	Stdout, Stderr io.Writer
	// Getenv reads EnvURL, EnvToken and EnvHeader; nil reads nothing (an
	// embedding app passes os.Getenv, or its own lookup).
	Getenv func(string) string
	// HTTPClient sends the requests; nil is a client with DefaultTimeout.
	HTTPClient *http.Client
	// Name is the program name in usage text; empty means "workflow".
	Name string
}

// errUsage marks a command line error: Run prints usage and exits 2.
var errUsage = errors.New("usage")

// usagef is a usage error with a message.
func usagef(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errUsage, fmt.Sprintf(format, args...))
}

// invocation is one run of the command: the API, the output and the flags
// every command shares.
type invocation struct {
	stdout io.Writer
	stderr io.Writer
	api    *api
	asJSON bool
}

// Run runs the CLI with args (without the program name) and returns the
// exit code: ExitOK, ExitError or ExitUsage.
func Run(ctx context.Context, args []string, opts Options) int {
	if opts.Stdout == nil {
		opts.Stdout = io.Discard
	}
	if opts.Stderr == nil {
		opts.Stderr = io.Discard
	}
	if opts.Getenv == nil {
		opts.Getenv = func(string) string { return "" }
	}
	if opts.Name == "" {
		opts.Name = "workflow"
	}
	stdout := &stickyWriter{w: opts.Stdout}
	opts.Stdout = stdout
	err := run(ctx, args, opts)
	if err == nil && stdout.err != nil {
		err = fmt.Errorf("write output: %w", stdout.err)
	}
	switch {
	case err == nil:
		return ExitOK
	case errors.Is(err, flag.ErrHelp):
		return ExitOK
	case errors.Is(err, errUsage):
		fprintf(opts.Stderr, "%s: %v\n", opts.Name, strings.TrimPrefix(err.Error(), errUsage.Error()+": "))
		fprintf(opts.Stderr, "run '%s help' for usage\n", opts.Name)
		return ExitUsage
	default:
		fprintf(opts.Stderr, "%s: %v\n", opts.Name, err)
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.forward != nil {
			printForward(opts.Stderr, apiErr.forward)
		}
		return ExitError
	}
}

func run(ctx context.Context, args []string, opts Options) error {
	var g globalFlags
	top := flag.NewFlagSet(opts.Name, flag.ContinueOnError)
	top.SetOutput(io.Discard)
	g.register(top, envDefaults(opts.Getenv))
	if err := top.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			usage(opts.Stdout, opts.Name)
			return err
		}
		return usagef("%v", err)
	}
	rest := top.Args()
	if len(rest) == 0 || rest[0] == "help" {
		if len(rest) > 1 {
			return commandHelp(opts, rest[1])
		}
		usage(opts.Stdout, opts.Name)
		if len(rest) == 0 {
			return usagef("no command")
		}
		return nil
	}
	var cmd *command
	for _, c := range commands() {
		if c.name == rest[0] {
			cmd = &c
			break
		}
	}
	if cmd == nil {
		return usagef("unknown command %q", rest[0])
	}
	fs := flag.NewFlagSet(opts.Name+" "+cmd.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	g.register(fs, g)
	runCommand := cmd.flags(fs)
	positional, err := parseInterleaved(fs, rest[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printCommandUsage(opts.Stdout, opts, *cmd, fs)
			return err
		}
		return usagef("%s: %v", cmd.name, err)
	}
	headers, err := buildHeaders(g, opts.Getenv)
	if err != nil {
		return err
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultTimeout}
	}
	api, err := newAPI(g.url, headers, noRedirects(httpClient))
	if err != nil {
		return usagef("%v", err)
	}
	if g.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.timeout)
		defer cancel()
	}
	if err := cmd.takes.check(cmd.name, positional); err != nil {
		return err
	}
	inv := &invocation{stdout: opts.Stdout, stderr: opts.Stderr, api: api, asJSON: g.asJSON}
	return runCommand(ctx, inv, positional)
}

// Main is the stand-alone binary's body: Run over the process's
// arguments, standard streams and environment, cancelled by an interrupt,
// then exit with its code.
func Main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := Run(ctx, os.Args[1:], Options{Stdout: os.Stdout, Stderr: os.Stderr, Getenv: os.Getenv})
	stop()
	os.Exit(code)
}
