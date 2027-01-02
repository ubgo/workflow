package lives

import (
	"errors"
	"math/rand"
)

// The moments in code of the host that only watches: its hooks and its observers.
var watcherPoints = []InsidePoint{BeforeTry, AfterTry, Told}

// lifeTrips has that code panic.
const lifeTrips = "a hook or an observer panics"

var errTrips = errors.New("a watcher panics")

// WatcherStories are what some life of a few thousand must have come to, beside its other stories.
func WatcherStories() []string {
	out := []string{}
	for _, p := range watcherPoints {
		out = append(out, lifeTrips+", "+string(p))
	}
	return out
}

// watcherActs are some acts while a watcher is at work: each panics, or does what acts has.
func watcherActs(r *rand.Rand, acts []string) []insideAct {
	var out []insideAct
	for range r.Intn(4) {
		out = append(out, insideAct{point: pick(r, watcherPoints...), nth: 1 + r.Intn(12), what: pick(r, lifeTrips, lifeTrips, pick(r, acts...))})
	}
	return out
}

// trips reports whether the watcher at p panics among these acts, and whether its pass is lost with it. A hook that
// panics changes nothing. An observer that does ends the pass, and the run is given back.
func trips(p InsidePoint, acts []insideAct) (panics, isLost bool) {
	for _, a := range acts {
		panics = panics || a.what == lifeTrips
	}
	return panics, panics && p == Told
}
