package journal

import (
	"slices"
	"strconv"
	"strings"
)

// This file names what a reset, a refusal and a run page speak of: the calls of a
// generation and the items of a Spawn.

// CallName is the name of a call on a page or in a message about its run: its
// record's key. When the run has more than one generation each of them numbers its
// calls from 0, so the name begins with the call's, counted from 1 ("g1/charge#0").
func CallName(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// callName is CallName, as this package calls it.
func callName(generations, generation int, key string) string {
	return CallName(generations, generation, key)
}

// ItemName is a Spawn item's name, "<hash>#<k>", from its child's identity
// (ChildLink.Identity). Package undo and the messages of a reset use it.
func ItemName(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }

// shortItem is an item as people read it: its hash cut to the shortest form,
// at least four digits, that no other item of the Spawn has.
func shortItem(links []ChildLink, identity string) string {
	hash, k, _ := strings.Cut(ItemName(identity), "#")
	for n := min(4, len(hash)); n < len(hash); n++ {
		if s := hash[:n] + "#" + k; len(matchItems(links, s)) == 1 {
			return s
		}
	}
	return hash + "#" + k
}

// matchItems are the identities of the items a name, shortened or not, fits.
func matchItems(links []ChildLink, item string) []string {
	hash, k, ok := strings.Cut(item, "#")
	var out []string
	for _, l := range links {
		h, n, _ := strings.Cut(ItemName(l.Identity), "#")
		if ok && hash != "" && strings.HasPrefix(h, hash) && n == k && !slices.Contains(out, l.Identity) {
			out = append(out, l.Identity)
		}
	}
	return out
}
