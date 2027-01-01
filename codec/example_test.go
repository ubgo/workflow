package codec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync/atomic"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// key makes a key for these examples. An app reads 32 random bytes from the
// place where it keeps its secrets.
func key(id string, b byte) codec.Key {
	return codec.Key{ID: id, Secret: bytes.Repeat([]byte{b}, 32)}
}

// A run in a folder whose files nobody reads without the keys.
func ExampleEncrypted() {
	dir, err := os.MkdirTemp("", "runs")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	c, err := codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{key("seal-1", 1)},
		Hash: []codec.Key{key("hash-1", 2)},
	})
	if err != nil {
		log.Fatal(err)
	}
	greet := workflow.Define("greet", func(ctx workflow.Ctx, name string) (string, error) {
		return "hello " + name, nil
	})

	ctx := context.Background()
	store := journal.WithCodec(filestore.Dir(dir), c)
	out, err := workflow.RunInline(ctx, greet, "alice", workflow.Store(store), workflow.RunIDOf("greet-1"))
	fmt.Println(out, err)

	// The same folder in a program that was not given the keys.
	_, err = workflow.RunInline(ctx, greet, "alice", workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("greet-1"))
	var missing *journal.MissingKeyError
	fmt.Println(errors.As(err, &missing))
	// Output:
	// hello alice <nil>
	// true
}

// The new key goes to the front, and the old one stays to read what it wrote.
func ExampleKeys() {
	hash := []codec.Key{key("hash-1", 9)}
	before, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("seal-1", 1)}, Hash: hash})
	if err != nil {
		log.Fatal(err)
	}
	after, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("seal-2", 2), key("seal-1", 1)}, Hash: hash})
	if err != nil {
		log.Fatal(err)
	}
	dropped, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("seal-2", 2)}, Hash: hash})
	if err != nil {
		log.Fatal(err)
	}

	ctx, info := context.Background(), workflow.CodecInfo{Run: "greet-1"}
	saved, err := before.Marshal(ctx, info, "alice")
	if err != nil {
		log.Fatal(err)
	}
	var name string
	if err := after.Unmarshal(ctx, info, saved, &name); err != nil {
		log.Fatal(err)
	}
	fmt.Println(name)
	fmt.Println(dropped.Unmarshal(ctx, info, saved, &name))
	// Output:
	// alice
	// workflow: this host does not hold seal:seal-1
}

// keyService stands for the service that keeps the keys.
type keyService struct {
	away bool
	keys codec.Keys
}

// errAway says that the service did not answer. Temporary makes an engine and package undo
// try again later; without it the run would stop for good.
type errAway struct{}

func (errAway) Error() string   { return "the key service does not answer" }
func (errAway) Temporary() bool { return true }

func (s *keyService) fetch(context.Context) (codec.Keys, error) {
	if s.away {
		return codec.Keys{}, errAway{}
	}
	return s.keys, nil
}

// sealing is all that codec.Encrypted returns can do, and a codec that wraps it hands on.
type sealing interface {
	workflow.Codec
	workflow.KeyHasher
	journal.KeyHolder
}

// vault is a codec with the keys that the service gave last. Passes use it side by side.
type vault struct {
	service *keyService
	now     atomic.Pointer[sealing]
}

// refresh fetches the keys. An app calls it at its start and then every few minutes: a new
// key is found by Holds only after that.
func (v *vault) refresh(ctx context.Context) error {
	keys, err := v.service.fetch(ctx)
	if err != nil {
		return err
	}
	c, err := codec.Encrypted(codec.JSON(), keys)
	if err != nil {
		return err
	}
	s := c.(sealing)
	v.now.Store(&s)
	return nil
}

// with runs fn, and once more with fresh keys when one is missing.
func (v *vault) with(ctx context.Context, fn func(sealing) error) error {
	err := fn(*v.now.Load())
	var missing *journal.MissingKeyError
	if !errors.As(err, &missing) {
		return err
	}
	if err := v.refresh(ctx); err != nil {
		return err
	}
	return fn(*v.now.Load())
}

func (v *vault) Name() string { return (*v.now.Load()).Name() }

func (v *vault) Marshal(ctx context.Context, info workflow.CodecInfo, val any) ([]byte, error) {
	return (*v.now.Load()).Marshal(ctx, info, val)
}

func (v *vault) Unmarshal(ctx context.Context, info workflow.CodecInfo, b []byte, val any) error {
	return v.with(ctx, func(s sealing) error { return s.Unmarshal(ctx, info, b, val) })
}

func (v *vault) KeyHashID() string { return (*v.now.Load()).KeyHashID() }

func (v *vault) KeyHash(ctx context.Context, id string, b []byte) (sum []byte, err error) {
	err = v.with(ctx, func(s sealing) error {
		sum, err = s.KeyHash(ctx, id, b)
		return err
	})
	return sum, err
}

func (v *vault) Holds(need string) bool { return (*v.now.Load()).Holds(need) }

// A codec whose keys come from a key service that is away now and then.
func Example_keyService() {
	ctx, info := context.Background(), workflow.CodecInfo{Run: "greet-1"}
	hash := []codec.Key{key("hash-1", 9)}
	service := &keyService{keys: codec.Keys{Seal: []codec.Key{key("seal-1", 1)}, Hash: hash}}
	here, there := &vault{service: service}, &vault{service: service}
	if err := here.refresh(ctx); err != nil {
		log.Fatal(err)
	}

	// A new key is in use, and another server has it already.
	service.keys.Seal = []codec.Key{key("seal-2", 2), key("seal-1", 1)}
	if err := there.refresh(ctx); err != nil {
		log.Fatal(err)
	}
	saved, err := there.Marshal(ctx, info, "alice")
	if err != nil {
		log.Fatal(err)
	}

	var name string
	service.away = true
	err = here.Unmarshal(ctx, info, saved, &name)
	fmt.Println(err, journal.Temporary(err), here.Holds("seal:seal-2"))

	service.away = false
	err = here.Unmarshal(ctx, info, saved, &name)
	fmt.Println(name, err, here.Holds("seal:seal-2"))

	// An engine takes it with engine.Codec(here), a store for RunInline with this:
	_ = journal.WithCodec(filestore.Dir("runs"), here)
	// Output:
	// the key service does not answer true false
	// alice <nil> true
}
