package cli

import (
	"strings"
	"testing"
)

// version set made its change: a failed read after it warns and exits 0.
func TestVersionSetReadFails(t *testing.T) {
	_, srv := newFake(t, map[string]answer{
		"POST /flows/order/version": {body: `{"ok":true}`},
		"GET /flows/order/version":  {status: 500, body: `{"error":{"code":"internal","message":"internal error"}}`},
	})
	code, _, errw := runCLI(t, srv, nil, "version", "set", "order", "2")
	if code != ExitOK || !strings.Contains(errw, "done, but reading the flow back failed") {
		t.Fatalf("exit %d %s", code, errw)
	}
	if code, _, _ := runCLI(t, srv, nil, "version", "show", "order"); code != ExitError {
		t.Fatalf("show with a failed read: exit %d", code)
	}
}
