package cli_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/ubgo/workflow/cli"
)

// An app that has a command of its own gives it the operator's commands under
// a name such as "app jobs". The exit code of the program is what Run returns.
func ExampleRun() {
	// This stands for the app's server, which mounts admin.NewHandler at /admin.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"paused":[{"queue":"mail"}]}`)
	}))
	defer server.Close()

	settings := map[string]string{cli.EnvURL: server.URL + "/admin", cli.EnvToken: "from the app's own settings"}
	code := cli.Run(context.Background(), []string{"pauses"}, cli.Options{
		Name:   "app jobs",
		Stdout: os.Stdout,
		Stderr: os.Stderr,
		Getenv: func(name string) string { return settings[name] },
	})
	if code != cli.ExitOK {
		os.Exit(code)
	}
	// Output:
	// QUEUE  FLOW
	// mail   -
}
