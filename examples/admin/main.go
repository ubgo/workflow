// Command admin is a chain of lamp shops that gives each shop's desk the admin's
// web page: who may see which runs, who may change them, and a list of what
// was changed. It is the code of docs/guides/admin.md.
//
// Without a flag it asks the admin as three people and prints the answers. With
// -serve it keeps running, so that you can click through the page yourself:
//
//	go run ./examples/admin -serve 127.0.0.1:8080
//
// With -shots it writes the pictures of the guide, see shots.go.
//
// The store is memory, the clock is moved by hand, and all people are made up.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
)

// snippet:person
// Person is somebody who has logged in.
type Person struct {
	Name string
	Shop string // "" is the head office, which has every shop
	Boss bool   // may change runs, not only look
}

// mayDo is the rule of the chain. It returns nil for yes.
func mayDo(_ context.Context, r admin.Request[Person]) error {
	if !r.Action.ReadOnly() && !r.Who.Boss {
		return errors.New("only a boss changes runs")
	}
	if r.Who.Shop == "" {
		return nil // the head office
	}
	switch r.Action {
	case admin.ActionUI, admin.ActionFeatures, admin.ActionListRuns, admin.ActionListFailures, admin.ActionListChanged:
		return nil // a list leaves out each run that ActionShowRun refuses
	case admin.ActionShowRun, admin.ActionPlanReset, admin.ActionResetRun, admin.ActionResumeRun, admin.ActionCancelRun, admin.ActionSend:
		if r.Resource.Labels["shop"] == r.Who.Shop {
			return nil
		}
	}
	return errors.New("this belongs to the head office")
}

// snippet:end

// snippet:mount
// mount puts the admin under /admin of the web server.
func mount(mux *http.ServeMux, eng *engine.Engine, login func(*http.Request) (Person, error), cursorKey []byte, log io.Writer) error {
	h, err := admin.NewHandler(
		admin.New(eng, admin.WithLabels()), // show the labels: the desk looks for its shop
		admin.Auth[Person]{Identify: login, Authorize: mayDo, Name: func(p Person) string { return p.Name }},
		admin.WithCursorKey(cursorKey),
		admin.WithAudit(func(_ context.Context, e admin.AuditEntry) {
			who, _ := e.Who.(Person)
			fmt.Fprintf(log, "audit: %s asked for %s, answer %d\n", who.Name, e.Action, e.Status)
		}),
	)
	if err != nil {
		return err
	}
	mux.Handle("/admin", http.StripPrefix("/admin", h))
	mux.Handle("/admin/", http.StripPrefix("/admin", h))
	return nil
}

// snippet:end

// people are those who can log in here.
var people = map[string]Person{
	"maria": {Name: "maria", Boss: true},
	"bob":   {Name: "bob", Shop: "lisbon", Boss: true},
	"carol": {Name: "carol", Shop: "oslo"},
}

// login reads the cookie that /login set. A real one looks a session up.
func login(r *http.Request) (Person, error) {
	c, err := r.Cookie("who")
	if err != nil {
		return Person{}, err
	}
	p, ok := people[c.Value]
	if !ok {
		return Person{}, errors.New("nobody of that name")
	}
	return p, nil
}

// setLogin is the login page of a play: it believes everybody.
func setLogin(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{Name: "who", Value: r.URL.Query().Get("as"), Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode})
	http.Redirect(w, r, "/admin/", http.StatusSeeOther)
}

// website is the shop's web server.
func (s *shop) website(log io.Writer) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /login", setLogin)
	return mux, mount(mux, s.eng, login, []byte("32 random bytes, kept as a secret"), log)
}

// ask sends one request as who, and returns the answer.
func ask(h http.Handler, who, method, path string) (int, []byte) {
	r := httptest.NewRequest(method, path, strings.NewReader("{}"))
	r.Header.Set("Content-Type", "application/json")
	r.AddCookie(&http.Cookie{Name: "who", Value: who})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code, w.Body.Bytes()
}

func run(ctx context.Context, w io.Writer) (err error) {
	s, err := open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.close(ctx)) }()
	h, err := s.website(w)
	if err != nil {
		return err
	}
	for _, who := range []string{"maria", "bob", "carol"} {
		_, body := ask(h, who, "GET", "/admin/runs?flow=order")
		var page admin.Page
		if err := json.Unmarshal(body, &page); err != nil {
			return err
		}
		fmt.Fprintf(w, "%s sees %d orders\n", who, len(page.Runs))
	}
	lisbon, oslo := s.runs["order-1003"], s.runs["order-1004"]
	for _, a := range []struct {
		who, method, path, what string
	}{
		{"bob", "GET", "/admin/runs/" + string(oslo), "bob opens an order of oslo"},
		{"bob", "GET", "/admin/schedules", "bob opens the schedules"},
		{"carol", "POST", "/admin/runs/" + string(oslo) + "/cancel", "carol cancels an order of her shop"},
		{"bob", "POST", "/admin/runs/" + string(lisbon) + "/cancel", "bob cancels an order of his shop"},
		{"mallory", "GET", "/admin/runs", "mallory opens the list"},
	} {
		code, _ := ask(h, a.who, a.method, a.path)
		fmt.Fprintf(w, "%s: %d %s\n", a.what, code, http.StatusText(code))
	}
	row, err := s.eng.Get(ctx, workflow.RunRef{ID: lisbon})
	fmt.Fprintln(w, "the order of lisbon is", row.Status)
	return err
}

// serve keeps the page up until ctx ends.
func serve(ctx context.Context, addr string) (err error) {
	s, err := open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.close(context.WithoutCancel(ctx))) }()
	h, err := s.website(os.Stdout)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: addr, Handler: h}
	defer context.AfterFunc(ctx, func() { _ = srv.Close() })()
	for name := range people {
		fmt.Printf("http://%s/login?as=%s\n", addr, name)
	}
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func main() {
	addr := flag.String("serve", "", "keep the page up at this address")
	dir := flag.String("shots", "", "write the pictures of the guide into this folder")
	chrome := flag.String("chrome", "chromium", "the Chrome or Chromium that takes them")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var err error
	switch {
	case *addr != "":
		err = serve(ctx, *addr)
	case *dir != "":
		err = shots(ctx, *dir, *chrome)
	default:
		err = run(ctx, os.Stdout)
	}
	if err != nil {
		log.Fatal(err)
	}
}
