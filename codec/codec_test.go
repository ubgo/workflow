package codec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var bg = context.Background()

// secret is an obviously made-up key.
func secret(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func key(id string, b byte) Key { return Key{ID: id, Secret: secret(b)} }

func must(t *testing.T, k Keys) workflow.Codec {
	t.Helper()
	c, err := Encrypted(JSON(), k)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSealAndOpen(t *testing.T) {
	c := must(t, Keys{Seal: []Key{key("s1", 1)}, Hash: []Key{key("h1", 9)}})
	in := workflow.CodecInfo{Run: "r1", RunKey: "order-1", Flow: "f", Key: "charge#0"}
	a, err := c.Marshal(bg, in, "hidden words")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := c.Marshal(bg, in, "hidden words")
	if bytes.Contains(a, []byte("hidden")) || bytes.Equal(a, b) || a[0] != 1 || a[1] != 2 || string(a[2:4]) != "s1" || len(a) != 4+12+len(`"hidden words"`)+16 {
		t.Fatalf("sealed: %q", a)
	}
	if c.Name() != "aes256gcm+json" {
		t.Error(c.Name())
	}
	opens := func(i workflow.CodecInfo, b []byte) error {
		var s string
		err := c.Unmarshal(bg, i, b, &s)
		if err == nil && s != "hidden words" {
			t.Errorf("opened as %q", s)
		}
		return err
	}
	// The same flow and key is the same reader, whichever run has it and wherever the payload went.
	for _, i := range []workflow.CodecInfo{in, {Run: "r2", RunKey: "order-1", Flow: "f"}, {
		RunKey:  "order-1",
		Flow:    "f",
		Key:     "other",
		Payload: workflow.CodecInfo{}.Payload,
	}} {
		if err := opens(i, a); err != nil {
			t.Errorf("%+v: %v", i, err)
		}
	}
	for name, i := range map[string]workflow.CodecInfo{
		"another key":                    {Run: "r1", RunKey: "order-2", Flow: "f"},
		"no key":                         {Run: "r1", Flow: "f"},
		"another flow":                   {Run: "r1", RunKey: "order-1", Flow: "g"},
		"a flow and key that read alike": {Run: "r1", RunKey: "rder-1", Flow: "fo"},
	} {
		if opens(i, a) == nil {
			t.Errorf("%s opened it", name)
		}
	}
	for i := range a { // any changed byte
		bad := bytes.Clone(a)
		bad[i] ^= 0x20
		if err := opens(in, bad); err == nil || strings.Contains(err.Error(), "hidden") {
			t.Errorf("byte %d changed: %v", i, err)
		}
	}
	for n := range len(a) {
		if opens(in, a[:n]) == nil {
			t.Errorf("%d bytes of it opened", n)
		}
	}
	if err := opens(in, []byte(`"hidden words"`)); err == nil {
		t.Error("plain JSON was taken for a sealed payload")
	}
}

func TestRotation(t *testing.T) {
	old := must(t, Keys{Seal: []Key{key("s1", 1)}, Hash: []Key{key("h1", 9)}})
	both := must(t, Keys{Seal: []Key{key("s2", 2), key("s1", 1)}, Hash: []Key{key("h2", 8), key("h1", 9)}})
	in := workflow.CodecInfo{Run: "r"}
	a, _ := old.Marshal(bg, in, 1)
	b, _ := both.Marshal(bg, in, 1)
	var n int
	if err := both.Unmarshal(bg, in, a, &n); err != nil || n != 1 {
		t.Errorf("a retired key: %v", err)
	}
	var missing *journal.MissingKeyError
	if err := old.Unmarshal(bg, in, b, &n); !errors.As(err, &missing) || missing.Need != "seal:s2" {
		t.Errorf("a key it does not hold yet: %v", err)
	}
	if old.Name() != both.Name() {
		t.Error("the name moved with the key")
	}
	oh, bh := old.(workflow.KeyHasher), both.(workflow.KeyHasher)
	x, _ := oh.KeyHash(bg, "h1", []byte("in"))
	y, _ := bh.KeyHash(bg, "h1", []byte("in"))
	z, _ := bh.KeyHash(bg, bh.KeyHashID(), []byte("in"))
	if !bytes.Equal(x, y) || bytes.Equal(y, z) || bh.KeyHashID() != "h2" || len(z) != 32 {
		t.Error("hashes under a retired and a new key")
	}
	if _, err := oh.KeyHash(bg, "h2", nil); !errors.As(err, &missing) || missing.Need != "hash:h2" {
		t.Errorf("a hash key it does not hold: %v", err)
	}
	for need, want := range map[string]bool{"seal:s1": true, "hash:h1": true, "seal:h1": false, "hash:s1": false, "seal:s2": false, "s1": false} {
		if got := old.(journal.KeyHolder).Holds(need); got != want {
			t.Errorf("Holds(%q) = %v", need, got)
		}
	}
}

func TestBadKeys(t *testing.T) {
	s, h := []Key{key("s", 1)}, []Key{key("h", 9)}
	for name, k := range map[string]Keys{
		"no seal key":      {Hash: h},
		"no hash key":      {Seal: s},
		"a short seal key": {Seal: []Key{{"s", secret(1)[:16]}}, Hash: h},
		"a long seal key":  {Seal: []Key{{"s", append(secret(1), 1)}}, Hash: h},
		"a short hash key": {Seal: s, Hash: []Key{{"h", secret(1)[:31]}}},
		"one id twice":     {Seal: []Key{key("s", 1), key("s", 2)}, Hash: h},
		"one secret":       {Seal: s, Hash: []Key{key("h", 1)}},
		"an empty id":      {Seal: []Key{key("", 1)}, Hash: h},
		"a bad id":         {Seal: []Key{key("a/b", 1)}, Hash: h},
		"a long id":        {Seal: []Key{key(strings.Repeat("a", 33), 1)}, Hash: h},
	} {
		if _, err := Encrypted(JSON(), k); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := Encrypted(nil, Keys{s, h}); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("no inner codec: %v", err)
	}
	if out := fmt.Sprintf("%v %+v %#v", Keys{s, h}, Keys{s, h}, s[0]); strings.Contains(out, "1 1 1") || strings.Contains(out, "0x1") {
		t.Errorf("a printed key shows its secret: %s", out)
	}
	mine := secret(9)
	c := must(t, Keys{s, []Key{{"h", mine}}}).(workflow.KeyHasher)
	a, _ := c.KeyHash(bg, "h", nil)
	mine[0] = 0
	if b, _ := c.KeyHash(bg, "h", nil); !bytes.Equal(a, b) {
		t.Error("the caller's slice is still in use")
	}
}

func TestKeysAreNotShown(t *testing.T) {
	k := Keys{Seal: []Key{key("s1", 'S')}, Hash: []Key{key("h1", 'H')}}
	js, err := json.Marshal(k)
	if err != nil {
		t.Fatal(err)
	}
	c := must(t, k)
	for _, s := range []string{string(js), fmt.Sprint(k), fmt.Sprintf("%+v %#v", k, k), fmt.Sprint(c), fmt.Sprintf("%+v", c), fmt.Sprintf("%#v", c)} {
		for _, bad := range []string{"SSSS", "HHHH", "U1NT", "SEhI", "72 72", "83 83", "0x48, 0x48", "0x53, 0x53"} {
			if strings.Contains(s, bad) {
				t.Errorf("a secret is shown: %.200s", s)
			}
		}
	}
}

// No verb of fmt prints the secret of a Key, nor of what holds one.
func TestNoVerbPrintsAKey(t *testing.T) {
	k := Key{"k1", bytes.Repeat([]byte{231}, 32)}
	if s := fmt.Sprintf("%v %+v %#v %s", k, k, k, k); strings.Contains(s, "231") {
		t.Fatalf("setting: the usual verbs show it: %s", s)
	}
	held := must(t, Keys{Seal: []Key{key("s1", 1)}, Hash: []Key{k}})
	for verb, shows := range map[string]string{"%x": "e7e7", "%d": "231", "%o": "347", "%b": "11100111", "%c": "\u00e7", "%U": "U+00E7"} {
		for _, v := range []any{k, &k, Keys{Hash: []Key{k}}, held} {
			if s := fmt.Sprintf(verb, v); strings.Contains(s, shows) {
				t.Errorf("%s of a %T shows the secret: %s", verb, v, s)
			}
		}
	}
}
