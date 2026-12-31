package cli

import (
	"net/http"
	"strings"
	"testing"
)

// A refusal to go back over a refund is printed whole, one line for each reason,
// each thing that was done and each way on; so is the list of an allowed preview.
func TestAForwardRefusalIsPrintedWhole(t *testing.T) {
	_, srv := newFake(t, map[string]answer{
		"POST /runs/r_1/reset": {status: http.StatusBadRequest, body: `{"error":{"code":"invalid","message":"one very long line","forward":{"why":["refund#0 gave back pay#0"],` +
			`"effects":[{"name":"pay#0/charge#0","state":"given back","by":"refund#0"},{"name":"mail#0","state":"stands"}],"ways":["start a new run"],"hidden":2}}}`},
		"GET /runs/r_1/reset-plan": {body: `{"from":"tell#0","attempt":2,"again":[],"kept":[],"effects":[{"name":"mail#0","state":"stands"}]}`},
	})
	code, _, errw := runCLI(t, srv, nil, "reset", "r_1", "--from", "pay#0", "--seen", "m1")
	want := "a run only goes forward once something of it was given back\nin the way: refund#0 gave back pay#0\ndid: pay#0/charge#0: given back by refund#0\ndid: mail#0: stands\ndid: 2 more, in runs you may not see\nway on: start a new run\n"
	if code == ExitOK || !strings.HasSuffix(errw, want) {
		t.Fatalf("exit %d:\n%s\nwant\n%s", code, errw, want)
	}
	if code, out, errw := runCLI(t, srv, nil, "reset", "r_1", "--from", "tell#0", "--preview"); code != ExitOK || !strings.Contains(out, "did: mail#0: stands\n") {
		t.Fatalf("exit %d: %s%s", code, out, errw)
	}
}
