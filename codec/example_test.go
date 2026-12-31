package codec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"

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
