package engine

import (
	"maps"
	"slices"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// bodies are the flow bodies a program registered, by flow and version. It has
// a lock of its own.
type bodies struct {
	mu sync.Mutex
	m  map[string]map[int]workflow.Definition
}

// versionOf is a body's version: one defined without Version is version 1.
func versionOf(d workflow.Definition) int { return max(d.Version(), 1) }

// add keeps a body, in place of one of the same flow and version.
func (b *bodies) add(d workflow.Definition) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = map[string]map[int]workflow.Definition{}
	}
	if b.m[d.Name()] == nil {
		b.m[d.Name()] = map[int]workflow.Definition{}
	}
	b.m[d.Name()][versionOf(d)] = d
}

// exact is the body of this very version.
func (b *bodies) exact(flow string, version int) (workflow.Definition, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d, ok := b.m[flow][version]
	return d, ok
}

// serving is the body that runs a run pinned to pin: the one a claim names
// (backend.ServedFlow.Body).
func (b *bodies) serving(flow string, pin int) (workflow.Definition, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var f backend.ServedFlow
	for v, d := range b.m[flow] {
		f.Versions = append(f.Versions, backend.ServedVersion{Version: v, UpgradeFrom: d.UpgradeFrom()})
	}
	v, ok := f.Body(pin)
	return b.m[flow][v], ok
}

// newest is the body of the flow's highest version, and that version; 0: none
// is registered.
func (b *bodies) newest(flow string) (workflow.Definition, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for v := range b.m[flow] {
		n = max(n, v)
	}
	return b.m[flow][n], n
}

// toCheck is the body that checks a payload made outside a pass: the one that
// serves version, else the newest.
func (b *bodies) toCheck(flow string, version int) (workflow.Definition, bool) {
	if version > 0 {
		if d, ok := b.serving(flow, version); ok {
			return d, true
		}
	}
	d, n := b.newest(flow)
	return d, n > 0
}

// flows are the names of the flows, sorted.
func (b *bodies) flows() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Sorted(maps.Keys(b.m))
}

// versions are the bodies of one flow by version, the caller's to keep.
func (b *bodies) versions(flow string) map[int]workflow.Definition {
	b.mu.Lock()
	defer b.mu.Unlock()
	return maps.Clone(b.m[flow])
}
