package seal_test

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/internal/seal"
)

func TestLost(t *testing.T) {
	type item struct {
		Name string
		note string
	}
	type order struct {
		At     time.Time
		Items  []item
		Any    any
		Next   *order
		Hidden int `json:"-"`
		By     map[string]int
	}
	now := time.Now()
	for _, c := range []struct {
		name  string
		live  order
		field string
		lost  bool
	}{
		{"a time loses only its monotonic reading", order{At: now}, "", false},
		{"nested", order{Next: &order{At: now, Items: []item{{Name: "a"}}}, By: map[string]int{"x": 1}}, "", false},
		{"an unexported field", order{Items: []item{{Name: "a"}, {Name: "b", note: "gone"}}}, "Items[1].note", true},
		{"a field json skips", order{Next: &order{Hidden: 1}}, "Next.Hidden", true},
		{"an integer in an any", order{Any: 1}, "Any", true},
		{"a string in an any", order{Any: "s"}, "", false},
		{"an empty list is not a nil one", order{Items: []item{}}, "", false},
	} {
		b, err := json.Marshal(c.live)
		if err != nil {
			t.Fatal(err)
		}
		var saved order
		if err := json.Unmarshal(b, &saved); err != nil {
			t.Fatal(err)
		}
		if field, lost := seal.Lost(c.live, saved); field != c.field && lost || lost != c.lost {
			t.Errorf("%s: %q %v, want %q %v", c.name, field, lost, c.field, c.lost)
		}
	}
	if _, lost := seal.Lost([]int{1}, []int(nil)); !lost {
		t.Error("a list that came back nil is the same")
	}
	if _, lost := seal.Lost(map[string]int{"a": 1}, map[string]int{"b": 1}); !lost {
		t.Error("another key is the same")
	}
	if _, lost := seal.Lost(nil, nil); lost {
		t.Error("nil is not nil")
	}
}

func TestLostDeepBelowOtherErrors(t *testing.T) {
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

// A tree whose decoder gives every node its parent back holds itself, by a pointer, a list
// or a map. Each node is compared once, and a field that is lost in it is still found.
func TestLostInATreeThatHoldsItself(t *testing.T) {
	type node struct {
		Name   string
		Parent *node
		Kids   []*node
		All    map[string]*node
		note   string
	}
	tree := func(note string) *node {
		root := &node{Name: "root", All: map[string]*node{}}
		for i := range 40 {
			root.Kids = append(root.Kids, &node{Name: strconv.Itoa(i), Parent: root, All: root.All})
			root.All[strconv.Itoa(i)] = root.Kids[i]
		}
		root.Kids[39].note = note
		return root
	}
	compared := make(chan string, 2)
	go func() {
		for _, note := range []string{"", "gone"} {
			field, lost := seal.Lost(tree(note), tree(""))
			compared <- fmt.Sprint(strings.HasSuffix(field, ".note"), lost)
		}
	}()
	for _, want := range []string{"false false", "true true"} {
		select {
		case got := <-compared:
			if got != want {
				t.Errorf("a field is named, and something is lost: %s, want %s", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("two small trees are still compared after 10 seconds")
		}
	}
}
