package seal_test

import (
	"encoding/json"
	"math/big"
	"net/netip"
	"net/url"
	"testing"
	"time"

	"github.com/ubgo/workflow/internal/seal"
)

// money writes its own JSON and has neither Equal nor Cmp: a computed 0 in its unexported
// field is the 0 that is read back.
type money struct{ cents *big.Int }

func (m money) MarshalJSON() ([]byte, error) { return m.cents.MarshalJSON() }
func (m *money) UnmarshalJSON(b []byte) error {
	m.cents = new(big.Int)
	return m.cents.UnmarshalJSON(b)
}

// decimal keeps its text beside its number once it was asked for it, and has an Equal on its
// pointer alone.
type decimal struct {
	n    int64
	text string
}

func (d *decimal) Equal(o *decimal) bool        { return d.n == o.n }
func (d *decimal) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &d.n) }
func (d decimal) MarshalJSON() ([]byte, error)  { return json.Marshal(d.n) }

// price writes only half of itself: that is a loss.
type price struct {
	cents    int64
	currency string
}

func (p price) MarshalJSON() ([]byte, error)  { return json.Marshal(p.cents) }
func (p *price) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &p.cents) }

// task has a Cmp that sorts by one field, and no JSON of its own.
type task struct {
	Rank int
	note string
}

func (t task) Cmp(o task) int { return t.Rank - o.Rank }

// shelf has a Cmp, its own JSON, and another result than an order.
type shelf struct{ note string }

func (shelf) Cmp(shelf) bool                { return true }
func (shelf) MarshalJSON() ([]byte, error)  { return []byte("{}"), nil }
func (*shelf) UnmarshalJSON(_ []byte) error { return nil }

// back saves live as JSON, reads it again and compares the two.
func back[T any](t *testing.T, live T) (string, bool) {
	t.Helper()
	b, err := json.Marshal(&live)
	if err != nil {
		t.Fatal(err)
	}
	var saved T
	if err := json.Unmarshal(b, &saved); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	return seal.Lost(live, saved)
}

// Types that write their own JSON keep more inside than it says. Each comes back the same as
// its zero, as a zero that was computed, and as a value.
func TestATypeThatWritesItselfIsNotLost(t *testing.T) {
	seven, zone := big.NewInt(7), time.FixedZone("", 3600)
	link, err := url.Parse("https://shop.example/a%2Fb?x=1#top")
	if err != nil {
		t.Fatal(err)
	}
	for name, lost := range map[string]func() (string, bool){
		"int, nil":             func() (string, bool) { return back(t, (*big.Int)(nil)) },
		"int, zero":            func() (string, bool) { return back(t, new(big.Int)) },
		"int, computed zero":   func() (string, bool) { return back(t, new(big.Int).Sub(seven, seven)) },
		"int, value":           func() (string, bool) { return back(t, big.NewInt(-7)) },
		"int, in a list":       func() (string, bool) { return back(t, []big.Int{*new(big.Int).Sub(seven, seven), *seven}) },
		"rat, zero":            func() (string, bool) { return back(t, new(big.Rat)) },
		"rat, computed zero":   func() (string, bool) { return back(t, new(big.Rat).Sub(big.NewRat(1, 3), big.NewRat(1, 3))) },
		"rat, whole":           func() (string, bool) { return back(t, big.NewRat(6, 3)) },
		"rat, value":           func() (string, bool) { return back(t, big.NewRat(-1, 3)) },
		"rat, in a list":       func() (string, bool) { return back(t, []big.Rat{{}, *big.NewRat(1, 3)}) },
		"float, zero":          func() (string, bool) { return back(t, new(big.Float)) },
		"float, computed zero": func() (string, bool) { return back(t, new(big.Float).Sub(big.NewFloat(1.5), big.NewFloat(1.5))) },
		"float, value":         func() (string, bool) { return back(t, big.NewFloat(1.5)) },
		"time, zero":           func() (string, bool) { return back(t, time.Time{}) },
		"time, computed zero":  func() (string, bool) { return back(t, time.Time{}.Add(time.Hour).Add(-time.Hour)) },
		"time, now":            func() (string, bool) { return back(t, time.Now()) },
		"time, in a zone":      func() (string, bool) { return back(t, time.Date(2026, 1, 1, 0, 0, 0, 0, zone)) },
		"addr, zero":           func() (string, bool) { return back(t, netip.Addr{}) },
		"addr, v4":             func() (string, bool) { return back(t, netip.MustParseAddr("192.0.2.1")) },
		"addr, v6 in a zone":   func() (string, bool) { return back(t, netip.MustParseAddr("fe80::1%eth0")) },
		"prefix, zero":         func() (string, bool) { return back(t, netip.Prefix{}) },
		"prefix, value":        func() (string, bool) { return back(t, netip.MustParsePrefix("192.0.2.0/24")) },
		"url, zero":            func() (string, bool) { return back(t, url.URL{}) },
		"url, value":           func() (string, bool) { return back(t, link) },
		"raw JSON":             func() (string, bool) { return back(t, json.RawMessage(`{"a":1}`)) },
		"money, computed zero": func() (string, bool) { return back(t, money{new(big.Int).Sub(seven, seven)}) },
		"money, value":         func() (string, bool) { return back(t, money{seven}) },
		"decimal, zero":        func() (string, bool) { return back(t, decimal{}) },
		"decimal, with a text": func() (string, bool) { return back(t, decimal{n: 7, text: "7"}) },
		"decimal, a pointer":   func() (string, bool) { return back(t, &decimal{n: 7, text: "7"}) },
	} {
		if field, lost := lost(); lost {
			t.Errorf("%s: it came back the same, and %q is called lost", name, field)
		}
	}
}

// What is gone is still found, also in a type that writes itself or can be compared.
func TestALossInATypeThatWritesItselfIsFound(t *testing.T) {
	long := new(big.Float).SetPrec(200).Quo(big.NewFloat(1), big.NewFloat(3))
	for name, lost := range map[string]func() (string, bool){
		"half of a price":             func() (string, bool) { return back(t, price{cents: 7, currency: "EUR"}) },
		"a note beside the rank":      func() (string, bool) { return back(t, task{Rank: 1, note: "gone"}) },
		"a Cmp that gives no order":   func() (string, bool) { return back(t, shelf{note: "gone"}) },
		"a float of more than 64 bit": func() (string, bool) { return back(t, long) },
		"the name in a url":           func() (string, bool) { return back(t, url.URL{User: url.User("ann")}) },
	} {
		if _, lost := lost(); !lost {
			t.Errorf("%s: it is gone, and nothing is called lost", name)
		}
	}
	if _, lost := seal.Lost(big.NewInt(7), big.NewInt(8)); !lost {
		t.Error("7 came back as 8, and nothing is called lost")
	}
	if _, lost := seal.Lost([]int{}, []int(nil)); !lost {
		t.Error("an empty list that the flow sees came back nil, and nothing is called lost")
	}
}
