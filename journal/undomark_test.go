package journal

import (
	"encoding/json"
	"reflect"
	"testing"
)

// A mark that was saved before its calls had a key names a call by its identity alone. It holds
// whatever has that identity, since nobody knows which one was meant.
func TestAMarkWithoutKeysHoldsEachKey(t *testing.T) {
	var old UndoMark
	if err := json.Unmarshal([]byte(`{"whole":false,"calls":["i/pay#0"]}`), &old); err != nil {
		t.Fatal(err)
	}
	if want := []UndoneCall{{Identity: "i/pay#0"}}; !reflect.DeepEqual(old.Calls, want) {
		t.Fatalf("read as %+v, want %+v", old.Calls, want)
	}
	for n := range 3 {
		counts := map[string]int{"i/pay#0": n}
		if got := old.held(counts); len(got) != 1 {
			t.Errorf("under count %d it holds %v", n, got)
		}
	}

	now := UndoMark{Calls: []UndoneCall{{Identity: "i/pay#0", Key: WithDecline("i/pay#0", 1)}}}
	text, err := json.Marshal(now)
	if err != nil {
		t.Fatal(err)
	}
	var back UndoMark
	if err := json.Unmarshal(text, &back); err != nil || !reflect.DeepEqual(back, now) {
		t.Fatalf("%s comes back as %+v, %v", text, back, err)
	}
	for n, want := range []int{0, 1, 0} {
		if got := back.held(map[string]int{"i/pay#0": n}); len(got) != want {
			t.Errorf("under count %d a mark of the key with count 1 holds %v", n, got)
		}
	}
}
