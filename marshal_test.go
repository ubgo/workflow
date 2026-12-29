package workflow

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

const leakMark = "sk_live_MATRIX"

type mxTok string

func (mxTok) WorkflowSecret() {}

// Four holders of a secret, each writing "R" from its own method: {value,
// pointer receiver} x {MarshalJSON, MarshalText}. Whether json calls the
// method depends on the receiver, on how the holder sits in its struct and on
// where json meets the struct.
type (
	jv struct{ Tok mxTok }
	jp struct{ Tok mxTok }
	tv struct{ Tok mxTok }
	tp struct{ Tok mxTok }
	// Two neighbours with a method of their own, so that Go promotes neither.
	sibJ struct{ City string }
	sibT struct{ City string }
	// A marked struct: json writes its field when it is embedded.
	mkA struct{ V string }
	mkB struct{ W string }
)

func (jv) MarshalJSON() ([]byte, error)   { return []byte(`"R"`), nil }
func (*jp) MarshalJSON() ([]byte, error)  { return []byte(`"R"`), nil }
func (tv) MarshalText() ([]byte, error)   { return []byte(`R`), nil }
func (*tp) MarshalText() ([]byte, error)  { return []byte(`R`), nil }
func (sibJ) MarshalJSON() ([]byte, error) { return []byte(`"S"`), nil }
func (sibT) MarshalText() ([]byte, error) { return []byte(`S`), nil }
func (mkA) WorkflowSecret()               {}
func (mkB) WorkflowSecret()               {}

// How a holder sits in a struct.
type (
	jv_named      struct{ F jv }
	jv_alone      struct{ jv }
	jv_besideJSON struct {
		jv
		sibJ
	}
	jv_besideText struct {
		jv
		sibT
	}
	jv_pointer       struct{ *jv }
	jv_pointerBeside struct {
		*jv
		sibJ
	}
	jv_deep     struct{ jv_besideJSON }
	jv_deepPair struct {
		jv_alone
		jv_far
	}
	jv_far      struct{ sibJ }
	jv_shadowed struct {
		jv
		sibJ
		Tok string
	}
	jp_named      struct{ F jp }
	jp_alone      struct{ jp }
	jp_besideJSON struct {
		jp
		sibJ
	}
	jp_besideText struct {
		jp
		sibT
	}
	jp_pointer       struct{ *jp }
	jp_pointerBeside struct {
		*jp
		sibJ
	}
	jp_deep     struct{ jp_besideJSON }
	jp_deepPair struct {
		jp_alone
		jp_far
	}
	jp_far      struct{ sibJ }
	jp_shadowed struct {
		jp
		sibJ
		Tok string
	}
	tv_named      struct{ F tv }
	tv_alone      struct{ tv }
	tv_besideJSON struct {
		tv
		sibJ
	}
	tv_besideText struct {
		tv
		sibT
	}
	tv_pointer       struct{ *tv }
	tv_pointerBeside struct {
		*tv
		sibT
	}
	tv_deep     struct{ tv_besideText }
	tv_deepPair struct {
		tv_alone
		tv_far
	}
	tv_far      struct{ sibT }
	tv_shadowed struct {
		tv
		sibT
		Tok string
	}
	tp_named      struct{ F tp }
	tp_alone      struct{ tp }
	tp_besideJSON struct {
		tp
		sibJ
	}
	tp_besideText struct {
		tp
		sibT
	}
	tp_pointer       struct{ *tp }
	tp_pointerBeside struct {
		*tp
		sibT
	}
	tp_deep     struct{ tp_besideText }
	tp_deepPair struct {
		tp_alone
		tp_far
	}
	tp_far      struct{ sibT }
	tp_shadowed struct {
		tp
		sibT
		Tok string
	}
	// Embedded under a json name: a field of its own, of an exported type or not.
	MxOpen       struct{ Tok mxTok }
	tagged_quiet struct {
		jv `json:"x"`
	}
	tagged_named struct {
		MxOpen `json:"x"`
	}
	tagged_beside struct {
		MxOpen `json:"x"`
		sibJ
	}
	// One type embedded along two paths: its own fields hide each other, those
	// of what it embeds do not (M1 blind review 14, B1).
	twoBase  struct{ jv_besideJSON }
	twoLeft  struct{ twoBase }
	twoRight struct{ twoBase }
	twoPaths struct {
		twoLeft
		twoRight
	}
	marked_pair struct {
		mkA
		mkB
	}
)

// mxPositions put a value where json meets it, addressable or not. The odd
// tags mean different things to different Go versions.
var mxPositions = map[string]func(reflect.Value) (reflect.Value, bool){
	"as is": func(v reflect.Value) (reflect.Value, bool) { return v, true },
	"pointer": func(v reflect.Value) (reflect.Value, bool) {
		p := reflect.New(v.Type())
		p.Elem().Set(v)
		return p, true
	},
	"interface": func(v reflect.Value) (reflect.Value, bool) { return reflect.ValueOf([]any{v.Interface()}), true },
	"slice": func(v reflect.Value) (reflect.Value, bool) {
		return reflect.Append(reflect.MakeSlice(reflect.SliceOf(v.Type()), 0, 1), v), true
	},
	"array": func(v reflect.Value) (reflect.Value, bool) {
		a := reflect.New(reflect.ArrayOf(1, v.Type())).Elem()
		a.Index(0).Set(v)
		return a, true
	},
	"map value": func(v reflect.Value) (reflect.Value, bool) {
		m := reflect.MakeMap(reflect.MapOf(reflect.TypeFor[string](), v.Type()))
		m.SetMapIndex(reflect.ValueOf("k"), v)
		return m, true
	},
	"map key": func(v reflect.Value) (reflect.Value, bool) {
		if !v.Comparable() {
			return v, false
		}
		m := reflect.MakeMap(reflect.MapOf(v.Type(), reflect.TypeFor[int]()))
		m.SetMapIndex(v, reflect.ValueOf(1))
		return m, true
	},
	"field":      mxField(`json:"f,omitempty"`),
	"odd option": mxField(`json:"f,embed"`),
	"odd embed":  mxField(`json:",embed"`),
	"odd name":   mxField("json:\"a`b\""),
}

func mxField(tag reflect.StructTag) func(reflect.Value) (reflect.Value, bool) {
	return func(v reflect.Value) (reflect.Value, bool) {
		s := reflect.New(reflect.StructOf([]reflect.StructField{{Name: "F", Type: v.Type(), Tag: tag}})).Elem()
		s.Field(0).Set(v)
		return s, true
	}
}

// Whatever encoding/json really writes decides (design 4.10; M1 blind reviews
// 12 and 13, B1 each). Every holder, in every way to sit in a struct, in every
// position inside every position: when what json writes holds the secret, the
// core refuses; and it refuses nothing else, but where the design says it is
// stricter than json (an odd tag, a shadowed field).
func TestSecretFollowsWhatJSONWrites(t *testing.T) {
	values := map[string]any{
		"jv/named":         jv_named{jv{leakMark}},
		"jv/alone":         jv_alone{jv{leakMark}},
		"jv/besideJSON":    jv_besideJSON{jv: jv{leakMark}},
		"jv/besideText":    jv_besideText{jv: jv{leakMark}},
		"jv/pointer":       jv_pointer{&jv{leakMark}},
		"jv/pointerBeside": jv_pointerBeside{jv: &jv{leakMark}},
		"jv/deep":          jv_deep{jv_besideJSON{jv: jv{leakMark}}},
		"jv/deepPair":      jv_deepPair{jv_alone: jv_alone{jv{leakMark}}},
		"jv/shadowed":      jv_shadowed{jv: jv{leakMark}, Tok: "ref"},
		"jv/itself":        jv{leakMark},
		"jv/nil pointer":   jv_pointerBeside{},
		"jp/named":         jp_named{jp{leakMark}},
		"jp/alone":         jp_alone{jp{leakMark}},
		"jp/besideJSON":    jp_besideJSON{jp: jp{leakMark}},
		"jp/besideText":    jp_besideText{jp: jp{leakMark}},
		"jp/pointer":       jp_pointer{&jp{leakMark}},
		"jp/pointerBeside": jp_pointerBeside{jp: &jp{leakMark}},
		"jp/deep":          jp_deep{jp_besideJSON{jp: jp{leakMark}}},
		"jp/deepPair":      jp_deepPair{jp_alone: jp_alone{jp{leakMark}}},
		"jp/shadowed":      jp_shadowed{jp: jp{leakMark}, Tok: "ref"},
		"jp/itself":        jp{leakMark},
		"jp/nil pointer":   jp_pointerBeside{},
		"tv/named":         tv_named{tv{leakMark}},
		"tv/alone":         tv_alone{tv{leakMark}},
		"tv/besideJSON":    tv_besideJSON{tv: tv{leakMark}},
		"tv/besideText":    tv_besideText{tv: tv{leakMark}},
		"tv/pointer":       tv_pointer{&tv{leakMark}},
		"tv/pointerBeside": tv_pointerBeside{tv: &tv{leakMark}},
		"tv/deep":          tv_deep{tv_besideText{tv: tv{leakMark}}},
		"tv/deepPair":      tv_deepPair{tv_alone: tv_alone{tv{leakMark}}},
		"tv/shadowed":      tv_shadowed{tv: tv{leakMark}, Tok: "ref"},
		"tv/itself":        tv{leakMark},
		"tv/nil pointer":   tv_pointerBeside{},
		"tp/named":         tp_named{tp{leakMark}},
		"tp/alone":         tp_alone{tp{leakMark}},
		"tp/besideJSON":    tp_besideJSON{tp: tp{leakMark}},
		"tp/besideText":    tp_besideText{tp: tp{leakMark}},
		"tp/pointer":       tp_pointer{&tp{leakMark}},
		"tp/pointerBeside": tp_pointerBeside{tp: &tp{leakMark}},
		"tp/deep":          tp_deep{tp_besideText{tp: tp{leakMark}}},
		"tp/deepPair":      tp_deepPair{tp_alone: tp_alone{tp{leakMark}}},
		"tp/shadowed":      tp_shadowed{tp: tp{leakMark}, Tok: "ref"},
		"tp/itself":        tp{leakMark},
		"tp/nil pointer":   tp_pointerBeside{},
		"tagged/quiet":     tagged_quiet{jv{leakMark}},
		"tagged/named":     tagged_named{MxOpen{leakMark}},
		"tagged/beside":    tagged_beside{MxOpen: MxOpen{leakMark}},
		"two paths":        twoPaths{twoLeft: twoLeft{twoBase{jv_besideJSON{jv: jv{leakMark}}}}},
		"marked/pair":      marked_pair{mkA: mkA{leakMark}},
	}
	leaks, kept, strict := 0, 0, 0
	for name, value := range values {
		for in, inner := range mxPositions {
			x, ok := inner(reflect.ValueOf(value))
			if !ok {
				continue
			}
			for out, outer := range mxPositions {
				y, ok := outer(x)
				if !ok {
					continue
				}
				at := name + ", " + in + " in " + out
				v := y.Interface()
				b, jerr := json.Marshal(v)
				leak := strings.Contains(string(b), leakMark)
				_, cerr := canonical(v)
				_, rerr := encodeResult(v)
				refused := errors.Is(cerr, ErrSecret)
				if refused != errors.Is(rerr, ErrSecret) {
					t.Errorf("%s: as an input %v, as a result %v", at, cerr, rerr)
				}
				switch {
				case leak && !refused:
					t.Errorf("%s: SAVED %s", at, b)
				case leak:
					leaks++
				case jerr != nil: // json writes nothing at all: refused either way
					if cerr == nil {
						t.Errorf("%s: json refuses it (%v), the core does not", at, jerr)
					}
				case refused && (strings.Contains(at, "odd") || strings.Contains(name, "shadowed")):
					strict++
				case refused:
					t.Errorf("%s: refused, though json writes %s", at, b)
				default:
					kept++
				}
			}
		}
	}
	t.Logf("%d hold the secret, %d do not, %d are refused in doubt", leaks, kept, strict)
	if leaks < 500 || kept < 500 || strict == 0 {
		t.Fatalf("the matrix proves little: %d leak, %d kept, %d in doubt", leaks, kept, strict)
	}
}

// The holder's own unexported field is never written by default, whichever
// way json goes, so it is never refused.
func TestSecretInAnUnexportedField(t *testing.T) {
	type quiet struct {
		tok mxTok
		N   int
	}
	for _, v := range []any{quiet{leakMark, 1}, &quiet{leakMark, 1}, []quiet{{leakMark, 1}}} {
		if b, err := encodeResult(v); err != nil || strings.Contains(string(b), leakMark) {
			t.Errorf("%T: %s %v", v, b, err)
		}
	}
}
