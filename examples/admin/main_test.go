package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err, "\n", &got)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

// The runs of the pictures are what the guide says of them.
func TestShop(t *testing.T) {
	s, err := open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	}()
	h, err := s.website(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]workflow.RunStatus{
		"order-1001": workflow.StatusDone, "order-1002": workflow.StatusDone, "order-1003": workflow.StatusFailed, "order-1004": workflow.StatusFailed,
		"order-1005": workflow.StatusWaiting, "order-1006": workflow.StatusWaiting, "remind-1001": workflow.StatusChanged,
	} {
		if row, err := s.eng.Get(t.Context(), workflow.RunRef{ID: s.runs[id]}); err != nil || row.Status != want {
			t.Errorf("%s is %s, %v, want %s", id, row.Status, err, want)
		}
	}
	for path, want := range map[string]struct {
		code int
		text string
	}{
		string(s.runs["order-1003"]) + "/reset-plan?from=courier%230": {200, `"kept":["charge#0","packed#0"]`},
		string(s.runs["order-1004"]) + "/reset-plan?from=charge%230":  {400, "refund#0 gave back charge#0"},
		string(s.runs["order-1003"]):                                  {200, "reset it from courier#0, the call that failed"},
	} {
		if code, body := ask(h, "maria", "GET", "/admin/runs/"+path); code != want.code || !strings.Contains(string(body), want.text) {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
	if code, _ := ask(h, "bob", "GET", "/admin/"); code != 302 {
		t.Errorf("the page itself: %d", code)
	}
	for _, sh := range s.list() {
		if _, err := os.Stat("../../docs/screenshots/admin-" + sh.name + ".png"); err != nil {
			t.Error(err)
		}
	}
}
