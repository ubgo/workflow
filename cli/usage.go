package cli

import (
	"flag"
	"io"
	"strings"
)

func usage(w io.Writer, name string) {
	fprintf(w, "%s is a client for the workflow admin API.\n\nUsage:\n  %s [--url URL] [--token T | --header 'K: V'] <command> [flags] [args]\n\nCommands:\n", name, name)
	for _, c := range commands() {
		fprintf(w, "  %-12s %-22s %s\n", c.name, c.args, c.summary)
	}
	fprintf(w, `
Global flags (before or after the command):
  --url URL        admin API mount point (env %s)
  --token T        bearer token (env %s)
  --header 'K: V'  extra header, repeatable (env %s holds one)
  --json           print the API's JSON instead of a table
  --timeout D      overall time limit for the command

Examples:
  %[4]s changed
  %[4]s inspect r_01J9Z...
  %[4]s reset r_01J9Z... --from ~start --preview
  %[4]s resume --all --flow order --status changed --dry-run
  %[4]s send r_01J9Z... approve true
  %[4]s pause --queue mail
  %[4]s --header 'Cookie: session=...' runs --flow order

Run '%[4]s help <command>' for a command's flags. Exit codes: 0 ok, 1 failed, 2 usage.
`, EnvURL, EnvToken, EnvHeader, name)
}

// commandHelp prints one command's usage.
func commandHelp(opts Options, name string) error {
	for _, c := range commands() {
		if c.name == name {
			fs := flag.NewFlagSet(opts.Name+" "+c.name, flag.ContinueOnError)
			var g globalFlags
			g.register(fs, envDefaults(opts.Getenv))
			c.flags(fs)
			printCommandUsage(opts.Stdout, opts, c, fs)
			return nil
		}
	}
	return usagef("unknown command %q", name)
}

func printCommandUsage(w io.Writer, opts Options, c command, fs *flag.FlagSet) {
	fprintf(w, "Usage: %s %s [flags] %s\n\n%s.\n\nFlags:\n", opts.Name, c.name, c.args, c.summary)
	fs.VisitAll(func(f *flag.Flag) {
		def := f.DefValue
		if f.Name == "token" || def == "" || def == "false" || def == "0s" || def == "0" || strings.HasSuffix(def, " headers") {
			def = "" // a token default came from the environment: never print it
		}
		if f.Name == "url" && def != "" {
			def = redactURL(def) // a password in the URL from the environment
		}
		if def != "" {
			def = " (default " + def + ")"
		}
		fprintf(w, "  --%-10s %s%s\n", f.Name, f.Usage, def)
	})
}
