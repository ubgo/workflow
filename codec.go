package workflow

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Codec, CodecInfo and KeyHasher are how a host stores payloads. The codec
// belongs to the host, not to a flow: it covers inputs, results and signals
// alike, and never changes what the journal compares, which is the canonical
// form of the plain value.
type (
	Codec     = journal.Codec
	CodecInfo = journal.CodecInfo
	KeyHasher = journal.KeyHasher
)

// jsonCodec is the default codec.
type jsonCodec struct{}

func (jsonCodec) Name() string { return journal.JSONCodec }

func (jsonCodec) Marshal(_ context.Context, _ CodecInfo, v any) ([]byte, error) {
	return marshal(v)
}

func (jsonCodec) Unmarshal(_ context.Context, _ CodecInfo, b []byte, v any) error {
	return unmarshal(b, v)
}

// marshal and unmarshal are the only callers of json.Marshal and
// json.Unmarshal in this package (TestOneJSONDoor), since those run the
// value's own methods: one that panics is one that failed, and the error of
// one that failed is safe to read from here on (safeError; design 4.6).
func marshal(v any) (b []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			b, err = nil, panicError("while a value was encoded", r)
		}
	}()
	b, err = json.Marshal(v)
	return b, safeError(err, "in an encoder's error")
}

func unmarshal(b []byte, v any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicError("while a value was decoded", r)
		}
	}()
	return safeError(json.Unmarshal(b, v), "in a decoder's error")
}

func codecOr(c Codec) Codec {
	if c == nil {
		return jsonCodec{}
	}
	return c
}

// codecNamed is the codec that wrote a payload: the host's own, or JSON, which
// every host has.
func codecNamed(host Codec, name string) (Codec, error) {
	switch name {
	case host.Name():
		return host, nil
	case "", journal.JSONCodec:
		return jsonCodec{}, nil
	}
	return nil, &journal.MissingKeyError{Need: "codec:" + name}
}

// giveBack is a codec that cannot work now, or not on this host: the run is
// given back, for later or for another host, and nothing about it is saved.
type giveBack struct {
	err     error
	sealing bool // the codec was asked to write
}

func (e giveBack) Error() string { return "workflow: the codec cannot work now: " + e.err.Error() }
func (e giveBack) Unwrap() error { return e.err }

// codecFailure sorts a codec's error: a giveBack, or the error as it is, which
// no wait and no other host mends.
func codecFailure(err error) error {
	var missing *journal.MissingKeyError
	if journal.Temporary(err) || errors.As(err, &missing) {
		return giveBack{err: err}
	}
	return err
}

func isGiveBack(err error) bool {
	var g giveBack
	return errors.As(err, &g)
}

// missingKeys is what this host lacked to read or match the run, so it waits for a
// host that has it. A key for sealing is none of that: each host seals under its
// own, so one without this key can go on with the run.
func missingKeys(err error) []string {
	var back giveBack
	var missing *journal.MissingKeyError
	if errors.As(err, &back) && back.sealing || !errors.As(err, &missing) {
		return nil
	}
	return []string{missing.Need}
}

// sealPayload passes plain JSON through a codec.
func sealPayload(ctx context.Context, c Codec, info CodecInfo, plain []byte) ([]byte, error) {
	b, err := c.Marshal(ctx, info, json.RawMessage(plain))
	if err != nil {
		err = codecFailure(fmt.Errorf("codec %s: %w", c.Name(), err))
		if back, ok := err.(giveBack); ok {
			back.sealing = true
			err = back
		}
		return nil, err
	}
	return b, nil
}

// openPayload is the plain JSON of saved bytes, read by the codec that wrote
// them.
func openPayload(ctx context.Context, host Codec, name string, info CodecInfo, b []byte) (json.RawMessage, error) {
	c, err := codecNamed(host, name)
	if err != nil {
		return nil, codecFailure(err)
	}
	var plain json.RawMessage
	if err := c.Unmarshal(ctx, info, b, &plain); err != nil {
		if err = codecFailure(err); !isGiveBack(err) {
			err = unopened{err}
		}
		return nil, err
	}
	return plain, nil
}

// unopened is a payload its codec refuses: bytes of another run, changed bytes,
// or a key that is not the one it was sealed with. No change of the code is
// behind it.
type unopened struct{ err error }

func (e unopened) Error() string { return "the payload does not open: " + e.err.Error() }
func (e unopened) Unwrap() error { return e.err }

// The hash schemes of keys and fingerprints: plain, or keyed by the host's
// codec, followed by the id of the hash key.
const (
	hashPlain = "sha256"
	hashKeyed = "hmac-sha256/"
)

// keyHashScheme is the scheme new runs of a host use for good.
func keyHashScheme(c Codec) string {
	if k, ok := c.(KeyHasher); ok {
		return hashKeyed + k.KeyHashID()
	}
	return hashPlain
}

// hashUnder hashes b under a scheme, in hex.
func hashUnder(ctx context.Context, c Codec, scheme string, b []byte) (string, error) {
	id, keyed := strings.CutPrefix(scheme, hashKeyed)
	if !keyed {
		h := sha256.Sum256(b)
		return hex.EncodeToString(h[:]), nil
	}
	k, ok := c.(KeyHasher)
	if !ok {
		return "", codecFailure(&journal.MissingKeyError{Need: "hash:" + id})
	}
	h, err := k.KeyHash(ctx, id, b)
	if err != nil {
		return "", codecFailure(fmt.Errorf("workflow: hash key %q: %w", id, err))
	}
	return hex.EncodeToString(h), nil
}

// fingerprint is "<scheme>:<hex>", so a pass can compare a record saved under
// an older scheme.
func fingerprint(ctx context.Context, c Codec, scheme string, canon []byte) (string, error) {
	h, err := hashUnder(ctx, c, scheme, canon)
	return scheme + ":" + h, err
}

// schemeOf is the scheme a fingerprint was made under.
func schemeOf(fp string) string {
	if i := strings.LastIndexByte(fp, ':'); i >= 0 {
		return fp[:i]
	}
	return hashPlain
}

// secret is a type that marks itself never to be saved. The check is by
// method set, so such a type imports nothing.
type secret interface{ WorkflowSecret() }

var secretType = reflect.TypeFor[secret]()

// refuseSecret walks a plain value and refuses one that holds a secret in a
// place encoding/json would write. It runs before any codec: an encrypted
// store still keeps a payload for its whole retention.
func refuseSecret(v any) error {
	if path, found := findSecret(reflect.ValueOf(v), "", false, walkPath{}); found {
		where := fmt.Sprintf("a %T holds one in %s", v, strings.TrimLeft(path, ". "))
		if path == "" {
			where = fmt.Sprintf("a %T is one", v)
		}
		return fmt.Errorf("%w: %s: pass a reference (a name, a vault path) and resolve it inside the action", ErrSecret, where)
	}
	return nil
}

// isSecretType reports whether a type says it is a secret.
func isSecretType(t reflect.Type) bool {
	return t.Implements(secretType) || t.Kind() != reflect.Interface && reflect.PointerTo(t).Implements(secretType)
}

// findSecret walks what encoding/json writes of v. odd says that its json tag
// is one the Go versions read in different ways, so nothing says that json
// calls its own marshaler: it is walked as if json did not.
func findSecret(v reflect.Value, path string, odd bool, way walkPath) (string, bool) {
	if !v.IsValid() || !odd && !canHoldSecret(v.Type()) {
		return "", false
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return "", false
		}
	}
	if isSecretType(v.Type()) {
		return path, true
	}
	if !odd && writesItself(v.Type(), v.CanAddr()) { // json calls its own method here: it decides what it writes (4.10)
		return "", false
	}
	leave, ok := way.enter(v)
	if !ok {
		return "", false
	}
	defer leave()
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return findSecret(v.Elem(), path, odd, way)
	case reflect.Struct:
		s := structOf(v.Type())
		for _, e := range s.inside { // json writes the fields of an embedded struct, marked or not
			if x := e.valueIn(v); x.IsValid() && isSecretType(x.Type()) {
				return path + e.place, true
			}
		}
		for _, f := range s.fields {
			if p, ok := findSecret(f.valueIn(v), path+f.place, f.odd, way); ok {
				return p, true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if p, ok := findSecret(v.Index(i), fmt.Sprintf("%s[%d]", path, i), false, way); ok {
				return p, true
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if p, ok := findSecret(it.Key(), path+" (a key)", false, way); ok {
				return p, true
			}
			if p, ok := findSecret(it.Value(), path+"[key]", false, way); ok {
				return p, true
			}
		}
	}
	return "", false
}

// writesItself reports whether encoding/json writes a value of type t with
// the type's own MarshalJSON or MarshalText. It follows encoding/json
// exactly, and is the one place here that knows its rule: a method on the
// value's own method set is always called, a pointer-receiver one only when
// the value is addressable where json meets it (a slice element, or what a
// pointer points to; never a value passed in an interface, a map value or an
// interface's content). reflect's CanAddr answers that, since json walks the
// same reflect values. A type json writes this way decides what is saved, so
// the secret walk does not go inside it; one that writes a secret it holds is
// its author's bug (design 4.10, the ent rule).
func writesItself(t reflect.Type, addressable bool) bool {
	if t.Kind() == reflect.Interface {
		return false
	}
	for _, m := range []reflect.Type{jsonMarshaler, textMarshaler} {
		if t.Implements(m) || addressable && t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(m) {
			return true
		}
	}
	return false
}

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

// noSecret caches the types that can hold no secret, so a value of plain
// strings and numbers costs one lookup.
var noSecret sync.Map // reflect.Type: bool

func canHoldSecret(t reflect.Type) bool {
	if v, ok := noSecret.Load(t); ok {
		return v.(bool)
	}
	can := typeMayHold(t, map[reflect.Type]bool{})
	noSecret.Store(t, can)
	return can
}

func typeMayHold(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	if t.Kind() == reflect.Interface || isSecretType(t) {
		return true
	}
	if writesItself(t, false) { // called wherever a value of t is; a pointer-receiver one is left to the value walk
		return false
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return typeMayHold(t.Elem(), seen)
	case reflect.Map:
		return typeMayHold(t.Key(), seen) || typeMayHold(t.Elem(), seen)
	case reflect.Struct:
		s := structOf(t)
		return slices.ContainsFunc(s.inside, func(e part) bool { return isSecretType(e.typ) }) ||
			slices.ContainsFunc(s.fields, func(f jsonField) bool { return f.odd || typeMayHold(f.Type, seen) })
	}
	return false
}

// walkPath is the way a walk through a value came, so a value that holds itself
// ends the walk and a deep one does not.
type walkPath map[step]bool

type step struct {
	t reflect.Type
	p uintptr
	n int
}

// enter adds a pointer, map or slice to the way, and reports false when it is
// on it already. leave takes it off.
func (w walkPath) enter(v reflect.Value) (leave func(), ok bool) {
	s := step{t: v.Type()}
	switch v.Kind() {
	case reflect.Slice:
		s.n = v.Len()
		fallthrough
	case reflect.Pointer, reflect.Map:
		s.p = v.Pointer()
	}
	if s.p == 0 {
		return func() {}, true
	}
	if w[s] {
		return nil, false
	}
	w[s] = true
	return func() { delete(w, s) }, true
}

// The host side of the rules above, for the engine of this module.
func init() {
	hostkit.JSON = jsonCodec{}
	hostkit.KeyHashScheme = keyHashScheme
	hostkit.SchemeOf = schemeOf
	hostkit.Fingerprint = fingerprint
	hostkit.Seal = sealPayload
	hostkit.Open = func(ctx context.Context, host journal.Codec, name string, info journal.CodecInfo, b []byte) ([]byte, error) {
		return openPayload(ctx, codecOr(host), name, info, b)
	}
	hostkit.GaveBack = isGiveBack
	hostkit.WatchHooks = watchHooks
	hostkit.Save = func(codes any, err error) *journal.SavedError {
		t, _ := codes.(*ErrorCodes)
		return saveError(t, err)
	}
	hostkit.Shown = func(codes any, status journal.RunStatus, s *journal.SavedError) error {
		t, _ := codes.(*ErrorCodes)
		return errorFromSaved(t, status, s)
	}
	hostkit.Failure = func(codes any, err error) (string, string) {
		t, _ := codes.(*ErrorCodes)
		return callAndCode(t, err)
	}
	hostkit.SettingsOf = func(def any) hostkit.Settings {
		d, ok := def.(Definition)
		if !ok {
			return hostkit.Settings{}
		}
		s := d.definition()
		b, _ := def.(interface{ hasBody() bool })
		sk, _ := def.(interface{ skipsWhenFull() bool })
		return hostkit.Settings{Queue: s.queue, Timeout: s.timeout, Body: b != nil && b.hasBody(), SkipWhenFull: sk != nil && sk.skipsWhenFull()}
	}
	hostkit.RunTimeout = errRunTimeout
}
