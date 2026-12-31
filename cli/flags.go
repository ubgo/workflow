package cli

import (
	"flag"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// globalFlags holds the flags every command accepts.
type globalFlags struct {
	url     string
	token   string
	headers headerFlags
	asJSON  bool
	timeout time.Duration
}

// headerFlags collects repeated --header "Name: value".
type headerFlags []string

func (h *headerFlags) String() string     { return fmt.Sprintf("%d headers", len(*h)) }
func (h *headerFlags) Set(v string) error { *h = append(*h, v); return nil }

// register adds the global flags to fs with def as their defaults, so
// they work before or after the command name: the command's flag set is
// registered with the values the top level parsed, and a later flag wins.
func (g *globalFlags) register(fs *flag.FlagSet, def globalFlags) {
	fs.StringVar(&g.url, "url", def.url, "admin API mount point, e.g. https://app.example.com/admin (env "+EnvURL+")")
	fs.StringVar(&g.token, "token", def.token, "bearer token for the Authorization header (env "+EnvToken+"); never printed")
	fs.Var(&g.headers, "header", "extra request header 'Name: value', repeatable (env "+EnvHeader+" holds one)")
	fs.BoolVar(&g.asJSON, "json", def.asJSON, "print the API's JSON answer instead of a table")
	fs.DurationVar(&g.timeout, "timeout", def.timeout, "overall time limit for the command (0: none)")
}

// envDefaults is the global flags' defaults from the environment.
func envDefaults(getenv func(string) string) globalFlags {
	return globalFlags{url: getenv(EnvURL), token: getenv(EnvToken)}
}

// buildHeaders turns --token, EnvHeader and --header into request
// headers. Header values are checked for a colon only; the server decides
// what it accepts.
func buildHeaders(g globalFlags, getenv func(string) string) (http.Header, error) {
	h := http.Header{}
	if g.token != "" {
		h.Set("Authorization", "Bearer "+g.token)
	}
	raw := []string(g.headers)
	if v := getenv(EnvHeader); v != "" {
		raw = append([]string{v}, raw...)
	}
	for _, line := range raw {
		k, v, ok := strings.Cut(line, ":")
		k = strings.TrimSpace(k)
		if !ok || k == "" || strings.ContainsAny(k, " \t") {
			// The value may be a secret: name the problem, not the value.
			return nil, usagef("--header wants 'Name: value' (got a value without a header name)")
		}
		h.Add(k, strings.TrimSpace(v))
	}
	return h, nil
}

// parseInterleaved parses fs over args, allowing flags after positional
// arguments ("retry r1 --dry-run"), which flag.Parse stops at. "--" ends
// the flags. A negative number or a JSON value in an argument's place
// ("send r1 offer -5") is an argument, not a flag.
func parseInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		for len(args) > 0 && isNegativeNumber(args[0]) {
			positional, args = append(positional, args[0]), args[1:]
		}
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		args = fs.Args()
		if len(args) == 0 {
			return positional, nil
		}
		if args[0] == "--" {
			return append(positional, args[1:]...), nil
		}
		positional = append(positional, args[0])
		args = args[1:]
	}
}

// isNegativeNumber tells a negative number ("-5", "-0.5") from a flag.
func isNegativeNumber(a string) bool {
	return len(a) > 1 && a[0] == '-' && (a[1] >= '0' && a[1] <= '9' || a[1] == '.')
}
