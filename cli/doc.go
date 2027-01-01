// Package cli is the workflow command: a client for the admin JSON API
// that github.com/ubgo/workflow/admin serves.
//
// It talks HTTP only and imports nothing but the standard library, so an
// operator's laptop installs it without the library, and one binary works
// with any server that serves the same API.
//
// Inspect says when an undo of the run began, and not what came of it: what undo.Run gave
// back it still shows as done. For a run that has stopped ask undo.Plan, in the program
// that has the actions.
//
// The admin URL comes from --url or WORKFLOW_ADMIN_URL; a bearer token
// from --token or WORKFLOW_ADMIN_TOKEN; any other header (a session
// cookie) from --header or WORKFLOW_ADMIN_HEADER. --json prints the
// server's answer as it came. Exit codes: 0 done, 1 the server refused or
// failed, 2 the command line is wrong.
//
// Run embeds the command in an app's own binary:
//
//	os.Exit(cli.Run(ctx, os.Args[1:], cli.Options{Stdout: os.Stdout, Stderr: os.Stderr, Getenv: os.Getenv}))
package cli
