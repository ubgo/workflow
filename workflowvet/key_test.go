package workflowvet

import "testing"

// A key and its text are one: whatever a flow, a function, a call or a schedule
// is called, the text read again is the same key.
func TestAKeyAndItsTextAreOne(t *testing.T) {
	names := []string{"report", "album.resize", "in", "out", "signal", "input", "result", "child", "schedule", "v2", "func"}
	var owners, functions, flows []owner
	for _, n := range names {
		owners = append(owners, owner{n, 1}, owner{n, 12})
		functions = append(functions, parseOwner("func "+n), parseOwner("func svc."+n), parseOwner("func svc[K, V]."+n))
		flows = append(flows, owner{flow: n}, owner{flow: "flows." + n})
	}
	ids := append([]string{"", "charge-1", `"a " + in`, `"result " + in`, "x v1 in", "a#b", "a#1", "a#02", "a#"}, names...)
	texts := map[string]payloadKey{}
	check := func(k payloadKey) {
		t.Helper()
		for n := range 4 {
			k := k.atPlace(n)
			text := k.String()
			if got, err := parseKey(text); err != nil || got != k {
				t.Errorf("%q is read as %#v, want %#v (%v)", text, got, k, err)
			}
			if other, ok := texts[text]; ok && other != k {
				t.Errorf("%#v and %#v have one text: %q", k, other, text)
			}
			texts[text] = k
		}
	}
	for _, o := range owners {
		check(payloadKey{owner: o, role: roleIn})
		check(payloadKey{owner: o, role: roleOut})
	}
	for _, id := range ids {
		for _, r := range []role{roleInput, roleResult, roleChildInput, roleChildResult} {
			for _, o := range append(functions, owners...) {
				check(payloadKey{owner: o, role: r, id: id})
			}
		}
		for _, o := range owners {
			check(payloadKey{owner: o, role: roleSignal, id: id})
		}
	}
	for _, id := range names { // a schedule's name is a constant
		for _, o := range flows {
			check(payloadKey{owner: o, role: roleSchedule, id: id})
		}
	}
}

// The texts are what is in the files of releases that are out.
func TestKeyText(t *testing.T) {
	report := owner{"report", 2}
	for text, k := range map[string]payloadKey{
		"report v2 in":                     {owner: report, role: roleIn},
		"report v2 in#2":                   {owner: report, role: roleIn, place: 2},
		"report v2 out":                    {owner: report, role: roleOut},
		"report v2 signal paid":            {owner: report, role: roleSignal, id: "paid"},
		"report v2 input charge":           {owner: report, role: roleInput, id: "charge"},
		"report v2 result in":              {owner: report, role: roleResult, id: "in"},
		"report v2 child input kid":        {owner: report, role: roleChildInput, id: "kid"},
		"report v2 child result kid#3":     {owner: report, role: roleChildResult, id: "kid", place: 3},
		"report schedule nightly":          {owner: owner{flow: "report"}, role: roleSchedule, id: "nightly"},
		"func child result result":         {owner: owner{flow: "func child"}, role: roleResult, id: "result"},
		"func svc[K, V].body result x + y": {owner: owner{flow: "func svc[K, V].body"}, role: roleResult, id: "x + y"},
	} {
		if got := k.String(); got != text {
			t.Errorf("%#v is written %q, want %q", k, got, text)
		}
		if got, err := parseKey(text); err != nil || got != k {
			t.Errorf("%q is read as %#v, want %#v (%v)", text, got, k, err)
		}
	}
	for _, text := range []string{"", "report", "report v2", "report v2 ", "report v2 other x", "report v2 result", "in", "report in", "in v2", "result x"} {
		if k, err := parseKey(text); err == nil {
			t.Errorf("%q is read as %#v, want an error", text, k)
		}
	}
}
