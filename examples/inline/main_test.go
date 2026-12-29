package main

import (
	"bytes"
	"context"
	"os"
	"testing"
)

func TestBobsDay(t *testing.T) {
	want, err := os.ReadFile("testdata/output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := run(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b.Bytes(), want) {
		t.Fatalf("printed:\n%s\nwant:\n%s", &b, want)
	}
}
