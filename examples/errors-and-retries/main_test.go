package main

import (
	"bytes"
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
)

// The program runs, and every output block of its guide is what it prints.
func TestGuideShowsTheRealOutput(t *testing.T) {
	var out bytes.Buffer
	if err := run(context.Background(), &out); err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("../../docs/concepts/errors-and-retries.md")
	if err != nil {
		t.Fatal(err)
	}
	blocks := regexp.MustCompile("(?s)```text\n(.*?)```").FindAllSubmatch(page, -1)
	if len(blocks) < 6 {
		t.Fatalf("%d output blocks in the guide", len(blocks))
	}
	for _, b := range blocks {
		if !strings.Contains(out.String(), string(b[1])) {
			t.Errorf("the guide shows\n%s\nand the program printed\n%s", b[1], out.String())
		}
	}
}
