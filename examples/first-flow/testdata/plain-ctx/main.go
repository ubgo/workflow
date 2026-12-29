// A saved call in a web handler: this program does not compile.
package main

import (
	"context"
	"net/http"

	"github.com/ubgo/workflow"
)

// snippet:wrong
func handler(w http.ResponseWriter, r *http.Request) {
	_, _ = workflow.Run(r.Context(), "hello", func(ctx context.Context) (string, error) {
		return "hello", nil
	})
}

// snippet:end

func main() { http.HandleFunc("/", handler) }
