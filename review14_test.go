package workflow

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

type (
	needDeep struct {
		Need string `workflow:"required"`
	}
	needBase  struct{ needDeep }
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
	needNoneL  struct{ needDeep }
	needNoneR  struct{ needDeep }
	needBehind struct {
		*needDeep
		Other int
	}

	oddPlain struct { // no required field
		A string `json:"it's"`
		B string `json:"a🙂"`
	}
	oddBeside struct {
		A    string `json:"it's"`
		Need string `workflow:"required"`
	}
	oddItself struct {
		Need string `json:"a🙂" workflow:"required"`
	}
	oddBelow struct { // the odd field may stand for, or hide, a field of the object
		A    string `json:"it's"`
		Pay  needDeep
		List []int
	}
	oddUnder struct {
		F needDeep `json:"it's"`
	}
	oddLeft  struct{ oddLeaf }
	oddLeaf  struct{ oddPlain }
	oddRight struct{ needBase }
	oddPaths struct { // the tag and the required field come into the object on two paths, two levels down
		oddLeft
		*oddRight
	}
	oddEmbed struct {
		ID   string
		Card *needDeep `json:",embed"`
	}
	oddEmbedNone struct {
		Card *oddPlain `json:",embed"`
		Need int       `workflow:"required"`
	}
	oddQuoted struct {
		Card needDeep `json:"card,'embed'"`
	}
	oddQuiet struct { // Go 1.27 drops the embedded field whole
		quietSelf `json:"M"`
		Need      string `workflow:"required"`
	}
	quietSelf  struct{ N int }
	quietBase  struct{ N int }
	namedQuiet struct { // no method of its own: every version writes it
		quietBase `json:"base"`
		Need      string `workflow:"required"`
	}
	otherOptions struct {
		Need string `json:"need,omitempty,zzz" workflow:"required"`
	}
	ownWay struct { // decodes itself: its fields are never checked
		A    string `json:"it's"`
		Need string `workflow:"required"`
	}
	ownAround struct{ In oddBeside }
	holdsOwn  struct {
		F ownWay
		G ownAround
		N needDeep
	}

	// Types that embed or point to each other in a circle.
	circleA struct{ *circleB }
	circleB struct {
		circleA `json:"it's"`
		X       int
		Need    string `workflow:"required"`
	}
	circleC struct {
		*circleD
		Next []circleC
		Need string `workflow:"required"`
	}
	circleD struct {
		*circleC
		By map[string]*circleD
	}
	circleE struct {
		F *circleF
		A int `json:"it's"`
	}
	circleF struct {
		E *circleE
		*circleF
	}
)

func (*quietSelf) MarshalJSON() ([]byte, error) { return []byte(`"R"`), nil }
func (*ownWay) UnmarshalJSON([]byte) error      { return nil }
func (*ownAround) UnmarshalJSON([]byte) error   { return nil }

// ends fails the test when fn does not end.
func ends(t *testing.T, name string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		panic(name + " does not end") // at once: what does not end eats memory
	}
}

// A required field in or below a JSON object with a tag the Go versions read
// differently is refused, whatever holds the type and wherever embedding
// brings the two together (design 4.9; M1 blind review 15).
func TestRequiredNeedsPlainTags(t *testing.T) {
	type gen[T any] struct{ Items []map[string]*T }
	for _, c := range []struct {
		v      any
		refuse string // the odd field the message names; "" for a type that is accepted
	}{
		{oddBeside{}, "A"}, {oddItself{}, "Need"}, {oddBelow{}, "A"}, {oddUnder{}, "F"},
		{oddPaths{}, "oddLeft.oddLeaf.oddPlain.A"}, {oddEmbed{}, "Card"}, {oddEmbedNone{}, "Card"}, {oddQuoted{}, "Card"}, {oddQuiet{}, "quietSelf"},
		{circleA{}, "circleB.circleA"}, {gen[oddBeside]{}, "A"}, {[]oddBeside{}, "A"}, {[2]*oddBeside{}, "A"}, {map[string][]oddBeside{}, "A"},
		{struct{ F struct{ G **oddBeside } }{}, "A"},
		{oddPlain{}, ""}, {struct{ A, B oddPlain }{}, ""}, {needTwice{}, ""}, {needNone{}, ""}, {needBehind{}, ""}, {namedQuiet{}, ""}, {otherOptions{}, ""},
		{holdsOwn{}, ""}, {circleC{}, ""}, {circleE{}, ""}, {circleF{}, ""}, {"", ""}, {struct{ V any }{}, ""},
		{struct { // side by side, never in one object nor one below the other
			L []oddPlain
			N needDeep
		}{}, ""},
	} {
		typ := reflect.TypeOf(c.v)
		ends(t, typ.String(), func() {
			for range 2 { // the second verdict comes from the cache
				for _, typ := range []reflect.Type{typ, reflect.PointerTo(typ), reflect.SliceOf(typ)} {
					err := plainTags(typ)
					if refused := errors.Is(err, ErrMisuse); refused != (c.refuse != "") || !refused && err != nil {
						t.Errorf("%s: %v", typ, err)
					} else if refused && !strings.Contains(err.Error(), "tag of its field "+c.refuse+" ") {
						t.Errorf("%s: the message names another field: %v", typ, err)
					}
				}
			}
		})
	}
}

// With plain tags the required check looks for exactly the fields json writes.
func TestRequiredFollowsJSON(t *testing.T) {
	check := func(name string, v any, missing bool, js ...string) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := checkRequired(b, reflect.TypeOf(v)); err != nil {
			t.Errorf("%s: json wrote %s: %v", name, b, err)
		}
		for _, js := range js {
			ends(t, name, func() {
				if err := checkRequired([]byte(js), reflect.TypeOf(v)); (err != nil) != missing {
					t.Errorf("%s: %s: %v, want missing %v", name, js, err, missing)
				}
			})
		}
	}
	check("two paths", needTwice{needLeft: needLeft{needBase{needDeep{"x"}}}}, true, `{}`, `{"Other":1}`, `{"Need":null}`)
	check("copies that hide each other", needNone{Other: 1}, false, `{}`)
	check("behind a nil pointer", needBehind{Other: 1}, false, `{}`, `{"Other":1}`)
	check("a circle", circleC{Need: "x"}, true, `{}`, `{"Need":"x","Next":[{}]}`, `{"Need":"x","By":{"k":{"By":{},"Next":[{}]}}}`)
	// An exact key first, then any other case of it, whatever the map's order.
	for range 50 {
		check("cases", needDeep{"x"}, false, `{"need":"x"}`, `{"need":null,"NEED":"x"}`, `{"Need":null,"nEED":"x"}`, `{"Need":"x","NEED":null}`)
		check("cases", needDeep{"x"}, true, `{"need":null,"NEED":null}`)
		check("nested cases", struct{ F needDeep }{needDeep{"x"}}, false, `{"f":{},"F":{"Need":"x"}}`, `{"F":{},"f":{"Need":"x"}}`)
		check("nested cases", struct{ F needDeep }{needDeep{"x"}}, true, `{"f":{},"F":{}}`)
	}
}
