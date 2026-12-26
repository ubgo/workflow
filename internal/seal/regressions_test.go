package seal_test

import (
	"encoding/json"
	"testing"

	"github.com/ubgo/workflow/internal/seal"
)

func TestRegressLostDeep(t *testing.T) {
	type node struct {
		Next *node
		note string
	}
	live := &node{note: "gone"}
	for range 60 {
		live = &node{Next: live}
	}
	b, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	var saved *node
	if err := json.Unmarshal(b, &saved); err != nil {
		t.Fatal(err)
	}
	if _, lost := seal.Lost(live, saved); !lost {
		t.Fatal("a field 60 nodes down is lost, and Lost says nothing is")
	}
}
