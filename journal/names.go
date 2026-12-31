package journal

import (
	"slices"
	"strconv"
	"strings"
)

// This file names what a reset, a refusal and a run page speak of: the calls of a
// generation and the items of a Spawn.

// callName is a record's name among those of a child. In a run that continued as
// new each generation numbers its calls from 0, so the name says which one it is
// of, counted from 1 ("g1/charge#0").
func callName(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// itemName is a Spawn item's name, "<hash>#<k>", from its child's identity.
func itemName(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }

// shortItem is an item as people read it: its hash cut to the shortest form,
// at least four digits, that no other item of the Spawn has.
func shortItem(links []ChildLink, identity string) string {
	hash, k, _ := strings.Cut(itemName(identity), "#")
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
		h, n, _ := strings.Cut(itemName(l.Identity), "#")
		if ok && hash != "" && strings.HasPrefix(h, hash) && n == k && !slices.Contains(out, l.Identity) {
			out = append(out, l.Identity)
		}
	}
	return out
}
