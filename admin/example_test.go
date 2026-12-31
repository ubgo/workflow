package admin_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// Everybody who is logged in may look, and maria may change things.
func ExampleNewHandler() {
	eng := engine.New(memory.New())
	h, err := admin.NewHandler(admin.New(eng), admin.Auth[string]{
		Identify: func(r *http.Request) (string, error) {
			if name := r.Header.Get("Person"); name != "" { // your app reads its session here
				return name, nil
			}
			return "", errors.New("log in first")
		},
		Authorize: func(_ context.Context, req admin.Request[string]) error {
			if req.Who == "maria" || req.Action.ReadOnly() {
				return nil
			}
			return errors.New("only maria changes things")
		},
	}, admin.WithCursorKey([]byte(strings.Repeat("k", admin.MinCursorKey)))) // yours is random, and secret
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/admin", http.StripPrefix("/admin", h))
	mux.Handle("/admin/", http.StripPrefix("/admin", h))

	ask := func(person, method, path, body string) {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Person", person)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		fmt.Printf("%q %s %s: %d\n", person, method, path, w.Code)
	}
	ask("", "GET", "/admin/queues", "")
	ask("bob", "GET", "/admin/queues", "")
	ask("bob", "POST", "/admin/pause", `{"queue":"mail"}`)
	ask("maria", "POST", "/admin/pause", `{"queue":"mail"}`)
	// Output:
	// "" GET /admin/queues: 401
	// "bob" GET /admin/queues: 200
	// "bob" POST /admin/pause: 403
	// "maria" POST /admin/pause: 200
}

// Count what a filter matches before you act on it.
func ExampleAdmin_CancelMatching() {
	remind := workflow.Define("remind", func(ctx workflow.Ctx, name string) (string, error) {
		return "reminded " + name, nil
	})
	ctx := context.Background()
	eng := engine.New(memory.New()) // no worker: the runs stay queued
	for _, name := range []string{"alice", "bob", "carol"} {
		if _, err := remind.Start(ctx, eng, name); err != nil {
			log.Fatal(err)
		}
	}

	a := admin.New(eng)
	filter := backend.RunQuery{Flow: "remind"}
	dry, err := a.CancelMatching(ctx, filter, true)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("would cancel", dry.Matched)

	done, err := a.CancelMatching(ctx, filter, false)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("cancelled", done.Changed)

	page, err := a.Runs(ctx, filter)
	if err != nil {
		log.Fatal(err)
	}
	for _, run := range page.Runs {
		fmt.Println(run.Flow, run.Status)
	}
	// Output:
	// would cancel 3
	// cancelled 3
	// remind cancelled
	// remind cancelled
	// remind cancelled
}
