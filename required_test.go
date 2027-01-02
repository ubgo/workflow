//lint:file-ignore SA5008 the odd tags are the test
//lint:file-ignore U1000 types that name themselves are the test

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
	caseStrict struct { // Go 1.27 matches the exact key only
		Need int `json:"need,case:strict" workflow:"required"`
	}
	newLetter struct { // a letter Go 1.24 does not know: json writes another key there
		Need string `json:"ᲊ" workflow:"required"`
	}
	latin struct {
		Need string `json:"größe_ığ-Ж.1" workflow:"required"`
	}
	quietBuf  struct{ N int }
	quietBufs struct { // its methods are not json's
		quietBuf `json:"buf"`
		Need     string `workflow:"required"`
	}
	quietZero  struct{ N int }
	quietZeros struct { // json asks IsZero only with omitzero
		quietZero `json:"zero"`
		Need      string `workflow:"required"`
	}
	dropsZero struct {
		quietZero `json:"zero,omitzero"`
		Need      string `workflow:"required"`
	}
	quietText struct{ N int }
	dropsText struct {
		quietText `json:"M"`
		Need      string `workflow:"required"`
	}
	quietReads struct{ N int }
	readsToo   struct{ M2 int }
	dropsReads struct { // two such types beside each other: neither method is the struct's own
		quietReads `json:"M"`
		readsToo
		Need string `workflow:"required"`
	}
	needPart struct {
		Need string `workflow:"required"`
		B    int
	}
	needPointer struct {
		*needPart
		Other int
	}
	tagL struct {
		A string `json:"x" workflow:"required"`
	}
	tagR struct {
		B string `json:"x"`
	}
	tagBoth struct { // two tagged fields of one name hide each other
		tagL
		*tagR // a pointer, so that go vet does not see it
		Other int
	}
	needTwoCases struct {
		Id string `json:"id" workflow:"required"`
		ID string `json:"ID"`
	}
	needTwoObjects struct {
		Pay needDeep
		PAY needDeep
	}
	needQuoted struct {
		Amount int `json:"amount,string" workflow:"required"`
	}
	needInside struct {
		Pay   needDeep
		Other int
	}
	needInsideToo struct {
		Pay needDeep `workflow:"required"`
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

	otherOwn struct{ X int }
	flatOwn  struct { // two embedded decoders: json calls neither, and reads their fields
		ownWay
		otherOwn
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

func (quietBuf) MarshalJSONTo(string)           {}
func (quietBuf) UnmarshalJSONFrom(string)       {}
func (quietBuf) AppendText(string)              {}
func (quietZero) IsZero() bool                  { return false }
func (*quietText) UnmarshalText([]byte) error   { return nil }
func (*readsToo) UnmarshalJSON([]byte) error    { return nil }
func (*quietReads) UnmarshalJSON([]byte) error  { return nil }
func (*quietSelf) MarshalJSON() ([]byte, error) { return []byte(`"R"`), nil }
func (*ownWay) UnmarshalJSON([]byte) error      { return nil }
func (*otherOwn) UnmarshalJSON([]byte) error    { return nil }
func (*ownAround) UnmarshalJSON([]byte) error   { return nil }

// ends fails the test when fn does not end.
func ends(t *testing.T, name string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		panic(name + " does not end") // at once: what does not end eats memory
	}
}

// A required field in or below a JSON object with a tag the Go versions read
// differently is refused, whatever holds the type and wherever embedding
// brings the two together.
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
		{oddPlain{}, ""}, {struct{ A, B oddPlain }{}, ""}, {needTwice{}, ""}, {needNone{}, ""}, {needBehind{}, ""}, {namedQuiet{}, ""}, {otherOptions{}, "Need"},
		{caseStrict{}, "Need"}, {newLetter{}, "Need"}, {latin{}, ""}, {quietBufs{}, ""}, {quietZeros{}, ""}, {dropsZero{}, "quietZero"},
		{dropsText{}, "quietText"}, {dropsReads{}, "quietReads"},
		{holdsOwn{}, ""}, {flatOwn{}, "ownWay.A"}, {circleC{}, ""}, {circleE{}, ""}, {circleF{}, ""}, {"", ""}, {struct{ V any }{}, ""},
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
	check("behind a pointer that was set", needPointer{needPart: &needPart{Need: "x"}}, true, `{"B":1}`, `{"B":1,"Other":2}`)
	check("behind a nil pointer", needPointer{Other: 1}, false, `{}`, `{"Other":1}`)
	check("two tags of one name", tagBoth{Other: 1}, false, `{}`, `{"Other":1}`)
	check("one key for two fields", needTwoCases{Id: "x"}, true, `{"Id":"x"}`, `{"ID":"x"}`, `{"id":null,"iD":"x"}`)
	check("one object for two fields", needTwoObjects{needDeep{"x"}, needDeep{"x"}}, true, `{"pAy":{}}`, `{"pAy":{"Need":"x"}}`)
	check("one key for each field", needTwoCases{Id: "x"}, false, `{"id":"x"}`, `{"id":"x","ID":"y"}`, `{"id":"x","iD":"y"}`)
	check("a quoted null", needQuoted{Amount: 1}, true, `{"amount":"null"}`, `{"amount": "null" }`, `{"amount":null}`)
	check("a quoted number", needQuoted{Amount: 1}, false, `{"amount":"0"}`)
	check("the word null", needDeep{"null"}, false, `{"Need":"null"}`)
	check("an object that is not there", needInside{Pay: needDeep{"x"}}, false, `{}`, `{"Other":1}`, `{"Pay":null}`)
	check("an object that is there", needInside{Pay: needDeep{"x"}}, true, `{"Pay":{}}`)
	check("null for a whole struct", needDeep{"x"}, true, `null`, ` null `)
	check("null for a nil pointer", &needDeep{"x"}, false, `null`, ` null `)
	check("null in a list", []needDeep{{"x"}}, true, `[{"Need":"x"},null]`, `[null]`)
	check("nil in a list of pointers", []*needDeep{nil, {"x"}}, false, `[null]`)
	check("null in a map", map[string]needDeep{"a": {"x"}}, true, `{"a":null}`)
	check("nil in a map of pointers", map[string]*needDeep{"a": nil}, false, `{"b":null}`)
	check("no list and no map", []needDeep(nil), false, `null`, `[]`)
	check("no map", map[string]needDeep(nil), false, `null`, `{}`)
	check("null for a struct that needs nothing of its own", needInside{Pay: needDeep{"x"}}, false, `null`)
	check("a required object", needInsideToo{Pay: needDeep{"x"}}, true, `{}`, `{"Pay":null}`, `{"Pay":{}}`)
	// An exact key first, then any other case of it, whatever the map's order.
	for range 50 {
		check("cases", needDeep{"x"}, false, `{"need":"x"}`, `{"need":null,"NEED":"x"}`, `{"Need":null,"nEED":"x"}`, `{"Need":"x","NEED":null}`)
		check("cases", needDeep{"x"}, true, `{"need":null,"NEED":null}`)
		check("nested cases", struct{ F needDeep }{needDeep{"x"}}, false, `{"f":{},"F":{"Need":"x"}}`, `{"F":{},"f":{"Need":"x"}}`)
		check("nested cases", struct{ F needDeep }{needDeep{"x"}}, true, `{"f":{},"F":{}}`)
	}
}

// The message for a field Go 1.27 drops says what helps: such a field has a
// plain name already.
func TestAdviceForAnOddTag(t *testing.T) {
	for _, c := range []struct {
		v    any
		want string
	}{{oddQuiet{}, "take its json name away"}, {caseStrict{}, "no option but omitempty, omitzero and string"}} {
		if err := plainTags(reflect.TypeOf(c.v)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%T: %v", c.v, err)
		}
	}
}
