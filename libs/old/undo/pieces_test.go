package undo_test

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
)

// With WF_STORIES=all the stories of a big table are played in so many pieces, since one alone takes an hour.
// The stories that begin with the same picks are a branch, and the pieces have the branches in turn.
const (
	tablePieces = 8
	branchPicks = 6
)

// branch are the first picks of the story, which it has in common with all others of its branch.
func (st *story) branch() []int { return st.made[:min(len(st.made), branchPicks)] }

// nextBranch is the first story after this one that is of another branch, nil after the last.
func (st *story) nextBranch() []int {
	n := len(st.branch())
	return (&story{made: st.made[:n], sizes: st.sizes[:n]}).next()
}

// eachStory plays every story of one piece of a table, and has each of them heard. Of a branch of another
// piece it plays the first story alone, to learn which branch comes next.
func eachStory(piece, pieces int, play func(want []int) *story, hear func(*story)) {
	n, last := -1, []int(nil)
	for want := []int{}; want != nil; {
		st := play(want)
		if n < 0 || !slices.Equal(st.branch(), last) {
			n, last = n+1, slices.Clone(st.branch())
		}
		if n%pieces != piece {
			want = st.nextBranch()
			continue
		}
		hear(st)
		want = st.next()
	}
}

// playTable plays the stories of a table, or a random share of a big one.
func playTable(t *testing.T, begin func([]int, *rand.Rand) *story, least int) {
	most := someStories
	if os.Getenv("WFTEST_ONSQL_DIR") != "" {
		most = storiesOnSQL
	} else if os.Getenv("WF_STORIES") == "all" || least <= someStories {
		if played := playPiece(t, begin, 0, 1); played < least {
			t.Errorf("%d stories, want at least %d", played, least)
		} else {
			t.Logf("%d stories, the whole table", played)
		}
		return
	}
	some, lies := rand.New(rand.NewSource(1)), lies{}
	for range most {
		st := begin(nil, some)
		lies.hear(st.play(), st.log)
	}
	t.Logf("%d stories, a random share of %d or more: task test:money plays each", most, least)
	lies.tell(t)
}

// playPiece plays one piece of a table, and says how many stories that are.
func playPiece(t *testing.T, begin func([]int, *rand.Rand) *story, piece, pieces int) (played int) {
	lies, lie := lies{}, ""
	eachStory(piece, pieces, func(want []int) *story {
		st := begin(want, nil)
		lie = st.play()
		return st
	}, func(st *story) {
		played++
		lies.hear(lie, st.log)
	})
	lies.tell(t)
	return played
}

// lies are the untrue words of the stories of a table: the log of the shortest story of each, and how many had it.
type lies map[string]*toldLie

type toldLie struct {
	stories  int
	shortest []string
}

func (l lies) hear(lie string, log []string) {
	if lie == "" {
		return
	}
	if l[lie] == nil {
		l[lie] = &toldLie{shortest: log}
	}
	l[lie].stories++
	if len(log) < len(l[lie].shortest) {
		l[lie].shortest = log
	}
}

func (l lies) tell(t *testing.T) {
	t.Helper()
	for _, lie := range slices.Sorted(maps.Keys(l)) {
		t.Errorf("%d stories: %s; the shortest:\n  %s", l[lie].stories, lie, strings.Join(l[lie].shortest, "\n  "))
	}
}

// The pieces of a table have each of its stories once, short ones and long ones.
func TestThePiecesOfATableHaveEachStoryOnce(t *testing.T) {
	stories := func(piece, pieces int) (made []string) {
		eachStory(piece, pieces, func(want []int) *story {
			st := &story{want: want}
			for i := range 9 { // a story ends at its first c, as some do before the end of a branch
				if st.pick(fmt.Sprint(i), []string{"a", "b", "c"}[:2+i%2]...) == "c" {
					break
				}
			}
			return st
		}, func(st *story) { made = append(made, fmt.Sprint(st.made)) })
		return made
	}
	all := stories(0, 1)
	if len(all) != 1<<9+1<<1+1<<3+1<<5+1<<7 {
		t.Fatalf("setting: %d stories in all", len(all))
	}
	var pieces []string
	for i := range tablePieces {
		of := stories(i, tablePieces)
		if len(of) < len(all)/tablePieces/2 {
			t.Errorf("piece %d has %d stories of %d, want about as many as each other", i+1, len(of), len(all))
		}
		pieces = append(pieces, of...)
	}
	slices.Sort(all)
	slices.Sort(pieces)
	if !slices.Equal(pieces, all) {
		t.Errorf("the pieces have %d stories, want the %d of the whole table, each once", len(pieces), len(all))
	}
}
