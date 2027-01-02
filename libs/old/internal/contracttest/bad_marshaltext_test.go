package contracttest

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

type (
	// rawID writes its bytes as they are, which need not be UTF-8.
	rawID [2]byte
	// rawByPointer does so where json can take its address alone.
	rawByPointer struct{ B []byte }
	// rawLetter is a byte that writes itself, so a slice of them is no binary to json.
	rawLetter byte
	// rawKey is a string: as the key of a map json writes it and not what its method says.
	rawKey string
	// rawBoth has a MarshalJSON too, which json asks for a value and never for a key.
	rawBoth [2]byte
	// hexID holds any bytes and writes none of them.
	hexID string
	// twoTexts has two embedded MarshalText, so none of its own, and json writes the fields.
	twoTexts struct {
		TextA
		TextB
	}
	TextA struct{ A string }
	TextB struct{ B string }
)

func (r rawID) MarshalText() ([]byte, error)         { return r[:], nil }
func (r rawBoth) MarshalText() ([]byte, error)       { return r[:], nil }
func (rawBoth) MarshalJSON() ([]byte, error)         { return []byte(`"ok"`), nil }
func (r *rawByPointer) MarshalText() ([]byte, error) { return r.B, nil }
func (r rawLetter) MarshalText() ([]byte, error)     { return []byte{byte(r)}, nil }
func (rawKey) MarshalText() ([]byte, error)          { return []byte("\xff"), nil }
func (h hexID) MarshalText() ([]byte, error)         { return []byte("ok"), nil }
func (TextA) MarshalText() ([]byte, error)           { return []byte("\xff"), nil }
func (TextB) MarshalText() ([]byte, error)           { return []byte("\xff"), nil }

// A type that writes itself with MarshalText is judged by the text that json gets of it:
// two ids with other bad bytes would be one input, and a result would come back as another.
func TestTextOfMarshalTextThatIsNotUTF8IsRefused(t *testing.T) {
	const real = "\uFFFD" // next to each value, so that the check has to look
	for name, x := range map[string]struct {
		v   any
		bad bool
	}{
		"a value":                            {rawID{0xff, 'x'}, true},
		"a good value":                       {rawID{'a', 'x'}, false},
		"a key of a map":                     {map[rawID]int{{0xff, 'x'}: 1}, true},
		"a good key of a map":                {map[rawID]int{{'a', 'x'}: 1}, false},
		"a key with both methods":            {map[rawBoth]int{{0xff, 'x'}: 1}, true},
		"a good key with both methods":       {map[rawBoth]int{{'a', 'x'}: 1}, false},
		"a value with both methods":          {rawBoth{0xff, 'x'}, false},
		"a nil pointer as a key":             {map[*rawID]int{nil: 1}, false},
		"what a pointer points to":           {&rawByPointer{[]byte("\xff")}, true},
		"an element of a slice":              {[]rawByPointer{{[]byte("\xff")}}, true},
		"a nil pointer":                      {(*rawByPointer)(nil), false},
		"a value whose method json asks not": {rawByPointer{[]byte("\xff")}, false},
		"a slice of bytes that write":        {[]rawLetter{'a', 0xff}, true},
		"binary":                             {[]byte("\xff"), false},
		"a string as a key":                  {map[rawKey]int{"a": 1}, false},
		"a bad string as a key":              {map[rawKey]int{"\xff": 1}, true},
		"bad bytes that are not written":     {hexID("\xff"), false},
		"methods that json does not ask":     {twoTexts{TextA{"a"}, TextB{"b"}}, false},
		"fields of an embedded struct":       {twoTexts{TextA{"a"}, TextB{"\xff"}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			v := []any{real, x.v}
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Count(string(b), real)+strings.Count(string(b), `\ufffd`) > 1; got != x.bad {
				t.Fatalf("setting: json writes %s, bad %v, want %v", b, got, x.bad)
			}
			_, err = workflow.RunInline(bg, workflow.Define("in", func(workflow.Ctx, any) (int, error) { return 1, nil }), any(v))
			if errors.Is(err, workflow.ErrMisuse) != x.bad || err != nil && !x.bad {
				t.Errorf("as an input: %v", err)
			}
			_, err = workflow.RunInline(bg, workflow.Define("out", func(workflow.Ctx, int) (any, error) { return v, nil }), 0)
			if errors.Is(err, workflow.ErrUnsaved) != x.bad || err != nil && !x.bad {
				t.Errorf("as a result: %v", err)
			}
		})
	}
}
