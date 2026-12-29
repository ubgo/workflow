package workflow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

type (
	needBase struct{ needDeep }
	needDeep struct {
		Need string `workflow:"required"`
	}
	needLeft  struct{ needBase }
	needRight struct{ needBase }
	needTwice struct { // json writes Need once: the copies are of needBase
		needLeft
		needRight
	}
	needNone struct { // json writes no Need: the two copies hide each other
		needNoneL
		needNoneR
		Other int
	}
	needNoneL struct{ needDeep }
	needNoneR struct{ needDeep }
	needSelf  struct { // holds itself, under a tag some versions take for a name
		*needSelf `json:"it's"`
		Need      string `workflow:"required"`
	}
	needBehind struct{ *needIn }
	needIn     struct {
		needLoose `json:"it's"`
	}
	needLoose struct {
		Need string `workflow:"required"`
		B    int
	}
)

// The required check looks for exactly the fields json writes, also where the
// Go versions read a tag differently (4.9, "The one opt-in"; M1 blind review
// 14, m1): what this Go writes always has them, and bytes with none of the
// possible names are refused.
func TestRequiredUnderAnOddTag(t *testing.T) {
	check := func(name string, full, into any, other ...string) {
		t.Helper()
		b, err := json.Marshal(full)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := checkRequired(b, reflect.TypeOf(into)); err != nil {
			t.Errorf("%s: json wrote %s: %v", name, b, err)
		}
		for _, js := range other { // what another json version writes
			if err := checkRequired([]byte(js), reflect.TypeOf(into)); err != nil {
				t.Errorf("%s: %s: %v", name, js, err)
			}
		}
		for _, js := range []string{`{}`, `{"Other":1}`} {
			if err := checkRequired([]byte(js), reflect.TypeOf(into)); err == nil || !strings.Contains(err.Error(), "required field") {
				t.Errorf("%s: %s is let in: %v", name, js, err)
			}
		}
	}
	quote := struct {
		Need string `json:"it's" workflow:"required"`
	}{"x"}
	check("a quote", quote, quote, `{"it":"x"}`, `{"it's":"x"}`, `{"Need":"x"}`)
	emoji := struct {
		Need string `json:"a🙂" workflow:"required"`
	}{"x"}
	check("an emoji", emoji, emoji, `{"a🙂":"x"}`, `{"Need":"x"}`)
	slash := struct {
		Need string `json:"a\\b" workflow:"required"`
	}{"x"}
	check("a backslash", slash, slash, `{"a":"x"}`, `{"Need":"x"}`)
	check("two paths", needTwice{needLeft: needLeft{needBase{needDeep{"x"}}}}, needTwice{})
	embed := struct {
		F needLoose `json:",embed" workflow:"required"`
	}{needLoose{"x", 1}}
	check("embed", embed, embed, `{"Need":"x","B":1}`, `{"F":{"Need":"x","B":1}}`)
	if err := checkRequired([]byte(`{"B":1}`), reflect.TypeOf(embed)); err == nil {
		t.Error("embed: a missing Need is let in")
	}
	odd := struct {
		needLoose `json:"it's"`
	}{needLoose{"x", 1}}
	check("an embedded struct with an odd name", odd, odd, `{"Need":"x","B":1}`, `{"it":{"Need":"x","B":1}}`)
	check("itself", needSelf{Need: "x"}, needSelf{}, `{"Need":"x"}`, `{"it":null,"Need":"x"}`)

	// What json leaves out for a reason of its own is not missing.
	fine := func(name string, v any, other ...string) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, js := range append(other, string(b)) {
			if err := checkRequired([]byte(js), reflect.TypeOf(v)); err != nil {
				t.Errorf("%s: %s: %v", name, js, err)
			}
		}
	}
	fine("copies that hide each other", needNone{Other: 1}, `{"Other":1}`)
	fine("behind a nil pointer", needBehind{}, `{}`)
	fine("a name another field has", struct {
		Need string `json:"a🙂" workflow:"required"`
		X    *int   `json:"Need"`
	}{Need: "x"}, `{"a🙂":"x","Need":null}`, `{"Need":null}`)
}
