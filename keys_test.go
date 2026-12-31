package workflow

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

const inst = "i_0123456789abcdef0123456789abcdef"

func TestIDRules(t *testing.T) {
	for _, ok := range []string{"a", "charge", "A-1._:@+=", strings.Repeat("x", 128)} {
		if err := validID("id", ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a b", "a#0", "a/b", "a~b", "é", "a\n", strings.Repeat("x", 129)} {
		if err := validID("id", bad); !errors.Is(err, ErrMisuse) {
			t.Errorf("%q was accepted: %v", bad, err)
		}
	}
	id := string(journal.NewRunID())
	for k, ok := range map[string]bool{"order-42/2": true, strings.Repeat("k", 255): true, "": false, strings.Repeat("k", 256): false, "a#1": false, "~schedule/x": false, "a b": false, id: false, "r_short": true} {
		if err := validRunKey("run key", k); (err == nil) != ok {
			t.Errorf("run key %q: %v", k, err)
		}
	}
	if validRunID(RunID(id)) != nil || validRunID("r~g1") == nil {
		t.Error("a run id is a run key or the library's own form")
	}
}

// madeKeys are every key the library makes for one id and one of everything
// else. No two of them, and none of two different ids, may be equal.
func madeKeys(id, flow, hash string, n, attempt int) []string {
	req := requestKey(inst, id, hash, n)
	call := journal.CallChild(req, flow)
	item := spawnItemKey(inst, id, hash, n)
	out := []string{runCallKey(inst, id, attempt)}
	for d := range 3 {
		out = append(out, journal.WithDecline(req, d), journal.WithDecline(call, d), journal.WithDecline(item, d))
	}
	for _, from := range []string{req, runCallKey(inst, id, attempt), journal.BodyKey(inst)} {
		out = append(out, derivedKey(from, "start", flow, hash, n), derivedKey(from, "send", flow, hash, n))
	}
	return out
}

func FuzzKeysNeverCollide(f *testing.F) {
	f.Add("a", "b", "f", "g", 0, 1)
	f.Add("a", "a:1", "call", "call", 1, 0)
	f.Add("spawn", "start", "send", "start", 11, 1)
	f.Fuzz(func(t *testing.T, id1, id2, flow1, flow2 string, n1, n2 int) {
		if validID("id", id1) != nil || validID("id", id2) != nil || validID("flow", flow1) != nil || validID("flow", flow2) != nil || n1 < 0 || n2 < 0 || n1 > 99999 || n2 > 99999 {
			t.Skip()
		}
		compareKeys(t, id1, flow1, n1, id2, flow2, n2)
	})
}

func compareKeys(t *testing.T, id1, flow1 string, n1 int, id2, flow2 string, n2 int) {
	t.Helper()
	const h = "0123456789abcdef"
	seen := map[string]int{}
	for i, k := range madeKeys(id1, flow1, h, n1, n1+1) {
		if len(k) > 512 {
			t.Fatalf("key of %d bytes: %s", len(k), k)
		}
		if validRunKey("k", k) == nil && !strings.Contains(k, "~a") {
			t.Fatalf("an author could give the key %s", k)
		}
		if j, dup := seen[k]; dup && !(flow1 == "" && i == j) {
			t.Fatalf("one call makes %s twice", k)
		}
		seen[k] = i
	}
	if id1 == id2 && flow1 == flow2 && n1 == n2 {
		return
	}
	for i, k := range madeKeys(id2, flow2, h, n2, n2+1) {
		j, same := seen[k]
		if !same {
			continue
		}
		// Keys that do not hold the flow, or not the id, are rightly equal
		// when what they do hold is.
		noFlow := i == 0 || i%3 != 2 && i <= 9
		if i == j && (id1 == id2 && n1 == n2 && noFlow || flow1 == flow2 && n1 == n2 && i >= 14) {
			continue
		}
		t.Fatalf("(%q,%q,%d) and (%q,%q,%d) both make %s", id1, flow1, n1, id2, flow2, n2, k)
	}
}

func TestKeysNeverCollideAtRandom(t *testing.T) {
	const letters = "ab01._-:@+="
	word := func() string {
		b := make([]byte, 1+rand.IntN(4))
		for i := range b {
			b[i] = letters[rand.IntN(len(letters))]
		}
		return string(b)
	}
	for range 50_000 {
		compareKeys(t, word(), word(), rand.IntN(12), word(), word(), rand.IntN(12))
	}
}

func TestKeyForms(t *testing.T) {
	const h = "0123456789abcdef"
	req := requestKey(inst, "ship", h, 2)
	tick := time.Date(2026, 3, 29, 3, 0, 0, 0, time.FixedZone("CEST", 7200))
	for got, want := range map[string]string{
		positionKey("page", 3):             "page#3",
		req:                                inst + "/ship~h" + h + "#2",
		journal.WithDecline(req, 1):        inst + "/ship~h" + h + "#2~d1",
		runCallKey(inst, "sms", 1):         inst + "/sms~a1",
		journal.CallChild(req, "shipping"): inst + "/ship~h" + h + "#2~call/shipping",
		journal.WithDecline(journal.CallChild(req, "sh"), 3):     inst + "/ship~h" + h + "#2~d3~call/sh",
		journal.WithDecline(spawnItemKey(inst, "kids", h, 0), 1): inst + "/kids/spawn/" + h + "#0~d1",
		derivedKey(req, "start", "mail", h, 1):                   req + "/start/mail/" + h + "#1",
		bodyKey(inst, map[string]int{inst + "/~body": 2}):        inst + "/~body~d2",
		scheduleKey("nightly", tick):                             "~schedule/nightly/2026-03-29T01:00:00Z",
		scheduleSlot("report", "nightly"):                        "~schedule/report/nightly",
	} {
		if got != want {
			t.Errorf("%s, want %s", got, want)
		}
	}
	long := strings.Repeat("x", 128)
	if n := len(journal.WithDecline(requestKey(inst, long, h, 99999), 999)); n > 192 {
		t.Errorf("a CallKey of %d bytes", n)
	}
}

func TestGenerationInstance(t *testing.T) {
	a := generationInstance(inst, 2, "h1")
	if a != generationInstance(inst, 2, "h1") || len(a) != len(inst) || !strings.HasPrefix(a, "i_") {
		t.Fatalf("not one id for one generation and input: %s", a)
	}
	for _, other := range []string{generationInstance(inst, 3, "h1"), generationInstance(inst, 2, "h2"), generationInstance("i_x", 2, "h1"), inst} {
		if other == a {
			t.Fatal("two generations share an instance id")
		}
	}
	if !isRunIDForm(string(inlineChildID("f", "some key"))) || inlineChildID("f", "a") == inlineChildID("f", "b") || inlineChildID("f", "a") == inlineChildID("g", "a") {
		t.Fatal("an inline child's id")
	}
}

func TestAddresses(t *testing.T) {
	a := journal.Address{Instance: inst, Attempt: 12, Key: "kids#3"}
	if got, ok := journal.ParseAddress(a.String()); !ok || got != a {
		t.Fatalf("%v %v", got, ok)
	}
	for _, s := range []string{a.EndSignal(), a.GroupSignal(), a.EndedSignal()} {
		if got, ok := journal.AddressOf(s); !ok || got != a {
			t.Errorf("%s: %v %v", s, got, ok)
		}
		if validID("signal name", s) == nil {
			t.Errorf("an author could name a signal %s", s)
		}
	}
	for _, bad := range []string{"", "x", "i@a/k", "i@a0/k", "i@a01/k", "i@a1/", "@a1/k", "approval"} {
		if _, ok := journal.ParseAddress(bad); ok {
			t.Errorf("%q parsed", bad)
		}
	}
	if journal.SignalName(journal.SignalKey(a.GroupSignal(), 0)) != a.GroupSignal() {
		t.Error("a signal's name does not come back from its key")
	}
}
