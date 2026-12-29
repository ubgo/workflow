// Command secrets is the code of the guide docs/concepts/secrets.md: a token
// that is refused before it is saved, a reference in its place, and a store
// that encrypts what it keeps.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// snippet:token
// Token is an API token. The method says: never save me.
type Token string

func (Token) WorkflowSecret() {}

type Connect struct {
	Shop  string `json:"shop"`
	Token Token  `json:"token"`
}

// snippet:end

// snippet:reference
type Shop struct {
	Name      string `json:"name"`
	TokenName string `json:"token_name"` // where the token is, never the token
}

type Sync struct {
	vault map[string]Token // your secret store
}

func (Sync) Name() string { return "shop.sync" }

func (s Sync) Run(ctx context.Context, shop Shop) (int, error) {
	token, ok := s.vault[shop.TokenName]
	if !ok {
		return 0, fmt.Errorf("no token named %s", shop.TokenName)
	}
	return ordersOf(shop.Name, token), nil
}

// snippet:end

// ordersOf stands for the shop's API.
func ordersOf(string, Token) int { return 12 }

// Base has a token of its own.
type Base struct {
	Token Token
}

// Shadowed hides Base's Token behind its own: encoding/json writes only the
// string.
type Shadowed struct {
	Base
	Token string
}

// Left keeps the token out of the JSON.
type Left struct {
	Shop  string `json:"shop"`
	Token Token  `json:"-"`
}

// Masked writes itself.
type Masked struct {
	Shop  string
	Token Token
}

// snippet:masked
func (m Masked) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"shop": m.Shop, "token": "(hidden)"})
}

// snippet:end

// check says whether a value may be a run's input.
func check[T any](ctx context.Context, w io.Writer, what string, v T) {
	flow := workflow.Define("check", func(workflow.Ctx, T) (bool, error) { return true, nil })
	_, err := workflow.RunInline(ctx, flow, v)
	if errors.Is(err, workflow.ErrSecret) {
		fmt.Fprintln(w, what+": refused")
		return
	}
	fmt.Fprintln(w, what+": saved, error:", err)
}

// snippet:key
// newKey makes a key of 32 random bytes. In an app, read them from your
// secret store.
func newKey(id string) codec.Key {
	secret := make([]byte, 32)
	_, _ = rand.Read(secret) // never fails
	return codec.Key{ID: id, Secret: secret}
}

// snippet:end

// store is a folder whose payloads are encrypted.
func store(dir string, keys codec.Keys) (journal.InlineStore, error) {
	// snippet:codec
	encrypted, err := codec.Encrypted(codec.JSON(), keys)
	if err != nil {
		return nil, err
	}
	return journal.WithCodec(filestore.Dir(dir), encrypted), nil
	// snippet:end
}

// Letter is a payload with personal data.
type Letter struct {
	To string `json:"to"`
}

func run(ctx context.Context, w io.Writer) error {
	// snippet:refused
	connect := workflow.Define("connect", func(ctx workflow.Ctx, in Connect) (string, error) {
		return "connected " + in.Shop, nil
	})
	_, err := workflow.RunInline(ctx, connect, Connect{Shop: "acme", Token: "made-up"})
	fmt.Fprintln(w, err)
	// snippet:end

	action := Sync{vault: map[string]Token{"shops/acme": "made-up"}}
	// snippet:accepted
	sync := workflow.Define("sync", func(ctx workflow.Ctx, shop Shop) (int, error) {
		return workflow.Do(ctx, "sync", action, shop)
	})
	orders, err := workflow.RunInline(ctx, sync, Shop{Name: "acme", TokenName: "shops/acme"})
	// snippet:end
	fmt.Fprintln(w, "orders:", orders, err)

	check(ctx, w, "an empty token", Connect{Shop: "acme"})
	check(ctx, w, "a shadowed token", Shadowed{Token: "acme"})
	check(ctx, w, `a token tagged json:"-"`, Left{Shop: "acme", Token: "made-up"})
	check(ctx, w, "a type with its own MarshalJSON", Masked{Shop: "acme", Token: "made-up"})

	dir, err := os.MkdirTemp("", "secrets")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	return encryption(ctx, w, dir)
}

// encryption runs one flow on a plain and on an encrypted folder, and then
// rotates the key.
func encryption(ctx context.Context, w io.Writer, dir string) error {
	letter := workflow.Define("letter", func(ctx workflow.Ctx, l Letter) (string, error) {
		return workflow.Run(ctx, "print", func(context.Context) (string, error) { return "printed for " + l.To, nil })
	})
	in := Letter{To: "maria"}

	if _, err := workflow.RunInline(ctx, letter, in, workflow.Store(filestore.Dir(filepath.Join(dir, "plain"))), workflow.RunIDOf("letter-1")); err != nil {
		return err
	}
	fmt.Fprintln(w, "plain store holds the name:", holds(filepath.Join(dir, "plain"), in.To))

	// snippet:keys
	first := codec.Keys{Seal: []codec.Key{newKey("seal-1")}, Hash: []codec.Key{newKey("hash-1")}}
	// snippet:end
	sealed := filepath.Join(dir, "sealed")
	s, err := store(sealed, first)
	if err != nil {
		return err
	}
	if _, err := workflow.RunInline(ctx, letter, in, workflow.Store(s), workflow.RunIDOf("letter-1")); err != nil {
		return err
	}
	fmt.Fprintln(w, "encrypted store holds the name:", holds(sealed, in.To))

	// An error's text is saved as it is.
	broken := workflow.Define("broken", func(ctx workflow.Ctx, l Letter) (string, error) {
		return "", fmt.Errorf("no address for %s", l.To)
	})
	_, err = workflow.RunInline(ctx, broken, in, workflow.Store(s), workflow.RunIDOf("letter-2"))
	fmt.Fprintln(w, "error:", err)
	fmt.Fprintln(w, "after the error it holds the name:", holds(sealed, in.To))

	// snippet:rotate
	second := newKey("seal-2")
	readBoth := codec.Keys{Seal: []codec.Key{first.Seal[0], second}, Hash: first.Hash}  // deploy 1, everywhere
	useSecond := codec.Keys{Seal: []codec.Key{second, first.Seal[0]}, Hash: first.Hash} // deploy 2
	tooEarly := codec.Keys{Seal: []codec.Key{second}, Hash: first.Hash}                 // the old key is gone
	// snippet:end
	for _, step := range []struct {
		name string
		keys codec.Keys
	}{{"deploy 1", readBoth}, {"deploy 2", useSecond}, {"old key dropped", tooEarly}} {
		s, err := store(sealed, step.keys)
		if err != nil {
			return err
		}
		out, err := workflow.RunInline(ctx, letter, in, workflow.Store(s), workflow.RunIDOf("letter-1")) // reads the saved output
		fmt.Fprintf(w, "%s: %q %v\n", step.name, out, err)
	}
	return nil
}

// holds reports whether a file below dir holds text, as it is or in base64,
// the form in which the journal's JSON keeps payload bytes.
func holds(dir, text string) bool {
	found := false
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		found = found || bytes.Contains(b, []byte(text)) || inBase64(b, text)
		return err
	})
	return found
}

// inBase64 looks for text inside every JSON string that decodes as base64.
func inBase64(b []byte, text string) bool {
	for _, part := range bytes.Split(b, []byte(`"`)) {
		if plain, err := base64.StdEncoding.DecodeString(string(part)); err == nil && bytes.Contains(plain, []byte(text)) {
			return true
		}
	}
	return false
}
