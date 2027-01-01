package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
)

type vault struct{ v string }

func (vault) WorkflowSecret() {}

type pointerVault struct{ V string }

func (*pointerVault) WorkflowSecret() {}

func TestSecretsAreRefused(t *testing.T) {
	type deep struct {
		M map[string][]any
	}
	//lint:ignore U1000 a field nothing reads is the test
	type hidden struct{ v vault }
	type skipped struct {
		V vault `json:"-"`
	}
	refused := []any{vault{"x"}, &vault{"x"}, struct{ A struct{ T vault } }{}, []vault{{}}, map[string]vault{"k": {}}, deep{map[string][]any{"a": {1, vault{"x"}}}}, struct{ P *pointerVault }{&pointerVault{}}, struct{ P pointerVault }{}, map[vault]int{{"x"}: 1}, [1]vault{}}
	for _, v := range refused {
		if err := refuseSecret(v); !errors.Is(err, ErrSecret) {
			t.Errorf("%T passed", v)
		} else if strings.Contains(err.Error(), "{x}") {
			t.Errorf("the message shows the value: %v", err)
		}
	}
	for _, v := range []any{nil, 1, "s", hidden{}, skipped{}, struct{ P *vault }{}, []vault{}, deep{}} {
		if err := refuseSecret(v); err != nil {
			t.Errorf("%T: %v", v, err)
		}
	}
}

// act is an action that returns 7.
type act struct{}

func (act) Name() string                          { return "act" }
func (act) Run(context.Context, int) (int, error) { return 7, nil }

// rehashed is a codec added later, which hashes keys its own way.
type rehashed struct{ jsonCodec }

func (rehashed) Name() string      { return "xor" }
func (rehashed) KeyHashID() string { return "k" }
func (rehashed) KeyHash(_ context.Context, _ string, b []byte) ([]byte, error) {
	return append([]byte("k"), b...), nil
}

// A record saved before the host had a codec with a key hash of its own still matches
// the same call, and not one with another input.
func TestARecordMatchesUnderACodecAddedLater(t *testing.T) {
	ctx, st := context.Background(), journal.NewMemoryJournal()
	fl := Define("f", func(ctx Ctx, _ int) (int, error) {
		if _, err := Do(ctx, "a", act{}, 1); err != nil {
			return 0, err
		}
		return 1, Sleep(ctx, "z", 0)
	})
	if _, err := RunInline(ctx, fl, 0, Store(st), RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, _ := st.View(ctx, "r")
	if v.Records[0].InputFP[:7] != "sha256:" {
		t.Fatal(v.Records[0].InputFP)
	}
	// The scheme is on the record, so the match works under the new codec; what
	// the old codec wrote is the codec's own to read.
	p := &pass{store: ctx, codec: rehashed{}}
	again := call{kind: journal.KindDo, what: "act", canon: []byte("1")}
	if err := p.sameCall(match{key: "a#0", rec: v.Records[0]}, again); err != nil {
		t.Fatal(err)
	}
	again.canon = []byte("2")
	if err := p.sameCall(match{key: "a#0", rec: v.Records[0]}, again); !errors.Is(err, ErrChanged) {
		t.Fatalf("another input under another scheme: %v", err)
	}
}

// TestDefinite: only a mark on the call's own failure is the provider's no.
func TestDefinite(t *testing.T) {
	no := Permanent(errors.New("declined"))
	other := &RunError{Err: &CallError{Message: "no such address", code: "permanent"}} // as the library builds it
	if !IsPermanent(other) {
		t.Fatal("the other run's failure is permanent")
	}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"none":                        {nil, false},
		"unmarked":                    {errors.New("timeout"), false},
		"marked":                      {no, true},
		"wrapped":                     {fmt.Errorf("card: %w", no), true},
		"joined":                      {errors.Join(errors.New("a"), no), true},
		"nothing was sent":            {unsentError{errors.New("x")}, true},
		"a result that is not saved":  {unsavedError{no}, false},
		"another run's":               {other, false},
		"a result that is not sealed": {unsealedError("no key"), false},
		"a no beside one not saved":   {errors.Join(no, unsavedError{no}), false},
		"another job's":               {&RunError{Err: no}, false},
		"another run's, wrapped":      {fmt.Errorf("receipt: %w", other), false},
		"another run's, marked here":  {Permanent(other), true},
		"another run's beside a no":   {errors.Join(other, no), true},
		"a lost reply beside a no":    {errors.Join(&RunError{Err: &CallError{Message: "timeout"}}, no), false},
	} {
		if got := isDefinite(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// A flow may join the errors of two calls whose results did not decode: the saved
// text quotes neither value, also when one text is a part of the other.
func TestASavedErrorQuotesNoValue(t *testing.T) {
	short, long := errors.New("cannot parse Jane"), errors.New("cannot parse Jane Roe, 1980")
	var n struct{ N int8 }
	number := json.Unmarshal([]byte(`{"N":4711}`), &n)
	for name, err := range map[string]error{
		"one":    decodeError("the input", "a", "b", long),
		"joined": errors.Join(decodeError("x#0", "a", "b", short), fmt.Errorf("then: %w", decodeError("y#0", "a", "b", long))),
		"number": decodeError("z#0", "a", "b", number),
	} {
		s := saveError(nil, err)
		for _, secret := range []string{"Jane", "Roe", "1980", "4711"} {
			if strings.Contains(s.Msg, secret) {
				t.Errorf("%s: the saved text quotes %s: %s", name, secret, s.Msg)
			}
		}
		if !strings.Contains(s.Msg, "read by b: ") || !errors.Is(err, ErrDecode) {
			t.Errorf("%s: %s", name, s.Msg)
		}
	}
}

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
	// of what it embeds do not.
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

// Whatever encoding/json really writes decides. Every holder, in every way to
// sit in a struct, in every position inside every position: when what json
// writes holds the secret, the core refuses; and it refuses nothing else, but
// where it is stricter than json on purpose (an odd tag, a shadowed
// field).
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

// refusing is a codec that marks its own errors permanent. It refuses what refuse says.
type refusing struct {
	jsonCodec
	refuse func(info CodecInfo, isSealing bool) bool
}

var errNoKey = errors.New("the key service refuses this payload")

func (c refusing) Marshal(ctx context.Context, info CodecInfo, v any) ([]byte, error) {
	if c.refuse(info, true) {
		return nil, Permanent(errNoKey)
	}
	return c.jsonCodec.Marshal(ctx, info, v)
}

func (c refusing) Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error {
	if c.refuse(info, false) {
		return Permanent(errNoKey)
	}
	return c.jsonCodec.Unmarshal(ctx, info, b, v)
}

// An action runs an order, and the codec refuses to open what it returned. That is no no to
// the action: a reset must send the same key again.
func TestAnActionGetsNoNoFromACodecBelow(t *testing.T) {
	order := Define("order", func(ctx Ctx, _ int) (int, error) { return Do(ctx, "charge", act{}, 1) })
	refuse := refusing{refuse: func(i CodecInfo, isSealing bool) bool {
		return !isSealing && i.Flow == "order" && i.Payload == journal.PayloadOutput && i.Key == ""
	}}
	st := journal.NewMemoryJournal()
	outer := Define("outer", func(ctx Ctx, _ int) (int, error) {
		return Run(ctx, "order", func(ctx context.Context) (int, error) {
			return RunInline(ctx, order, 1, Store(journal.WithCodec(journal.NewMemoryJournal(), refuse)))
		}, Retry(RetryPolicy{Attempts: 1}))
	})
	_, err := RunInline(t.Context(), outer, 1, Store(st), RunIDOf("r"))
	v, verr := st.View(t.Context(), "r")
	if err == nil || IsPermanent(err) || verr != nil || len(v.Records) != 1 || v.Records[0].Definite {
		t.Errorf("%v, records %+v, %v; want a failure that is no no", err, v.Records, verr)
	}
}

// failedHost has a run that failed and that nobody repairs.
type failedHost struct {
	Host
	giveUp func()
}

func (h failedHost) Wait(context.Context, RunRef) (Outcome, error) {
	h.giveUp()
	return Outcome{Status: StatusFailed, Error: "no courier"}, nil
}

// Who waits with Final gives up, for a reason that is marked permanent. The run may have charged.
func TestFinalThatIsGivenUpIsNoNo(t *testing.T) {
	closing := errors.New("the shop closes")
	ctx, stop := context.WithCancelCause(t.Context())
	h := failedHost{giveUp: func() { stop(Permanent(closing)) }}
	fl := Define("order", func(Ctx, int) (int, error) { return 0, nil })
	if _, err := fl.Attach(h, RunRef{ID: "r"}).Final(ctx); !errors.Is(err, closing) || IsPermanent(err) {
		t.Errorf("%v, permanent: %v; want why the ctx ended, and no no", err, IsPermanent(err))
	}
}

// The codec refuses for good to open the input of a run that goes on, so the run stops as
// changed. What it did before stands.
func TestAChangedRunIsNoNo(t *testing.T) {
	saved := (*ErrorCodes)(nil).save(changedBy(unopened{Permanent(errNoKey)}))
	err := runError(nil, RunRef{ID: "r"}, StatusChanged, saved.Msg, saved.Code, nil, "")
	if !isSavedPermanent(saved.Code) || !errors.Is(err, ErrChanged) || IsPermanent(err) {
		t.Errorf("%v with the code %q, permanent: %v; want it changed, and no no", err, saved.Code, IsPermanent(err))
	}
	if code := (*ErrorCodes)(nil).Code(err); isSavedPermanent(code) {
		t.Errorf("an action that returns it is saved with %q", code)
	}
	if both := errors.Join(Permanent(errors.New("declined")), err); IsPermanent(both) || isDefinite(both) {
		t.Errorf("%v: a refusal beside it does not speak for it", both)
	}
	if !isDefinite(Permanent(err)) {
		t.Error("an action that knows that nothing was done may say so around it")
	}
}

// What somebody marked, and is no *RunError, is not permanent at the doors RunInline and
// Result. It keeps its text and all that can be found in it. An error without a mark stays as
// it is.
func TestUntold(t *testing.T) {
	plain := errors.New("the disk is full")
	if untold(nil) != nil || untold(plain) != plain {
		t.Error("an error without a mark was changed")
	}
	no := &RunError{Status: StatusFailed, Err: Permanent(plain)}
	if err := untold(no); err != error(no) || !IsPermanent(err) {
		t.Errorf("%v: a run that did nothing and was refused is permanent", err)
	}
	err := untold(Permanent(&journal.MissingKeyError{Need: "k"}))
	var missing *journal.MissingKeyError
	if IsPermanent(err) || !errors.As(err, &missing) || err.Error() != missing.Error() {
		t.Errorf("%v: want it not permanent, with what it holds", err)
	}
	if both := errors.Join(Permanent(plain), err); IsPermanent(both) {
		t.Errorf("%v: a refusal beside it does not speak for it", both)
	}
}
