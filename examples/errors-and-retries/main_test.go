package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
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

// One no beside an answer that never came is no no, in whatever order the two stand.
func TestALostAnswerBesideANo(t *testing.T) {
	lost, no := errors.New("the connection broke"), workflow.Permanent(ErrDeclined)
	for what, err := range map[string]error{"as on the page": neitherPaid(lost), "the other way round": errors.Join(no, noReply{lost})} {
		if workflow.IsPermanent(err) || !errors.Is(err, ErrDeclined) {
			t.Errorf("%s: permanent: %v, %v", what, workflow.IsPermanent(err), err)
		}
	}
	if !workflow.IsPermanent(errors.Join(lost, no)) {
		t.Error("the page says that without the method the no speaks for both")
	}
}
