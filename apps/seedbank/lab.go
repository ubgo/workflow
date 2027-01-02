package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// LabBusy is the lab's answer "come back later".
type LabBusy struct{ After time.Duration }

func (LabBusy) Error() string { return "lab: come back later" }

// Finding is what the lab says of one sample. Germinated is in percent.
type Finding struct {
	Spoiled    bool `json:"spoiled,omitempty"`
	Germinated int  `json:"germinated"`
}

// Lab is the fake lab. It works by the name of the sample, so an order sent twice is one.
type Lab struct {
	mu      sync.Mutex
	plan    map[string]Finding   // what comes of a sample; the default is a good one
	orders  map[string]time.Time // when a sample was ordered first
	stopped map[string]bool
	busy    int
	down    string // samples whose name begins so get no answer
	calls   []time.Time
}

func newLab() *Lab {
	return &Lab{plan: map[string]Finding{}, orders: map[string]time.Time{}, stopped: map[string]bool{}}
}

// Plan sets what comes of a sample, for the demo and the tests.
func (l *Lab) Plan(sample string, f Finding) { l.mu.Lock(); defer l.mu.Unlock(); l.plan[sample] = f }

// Busy makes the lab answer "come back later" n times.
func (l *Lab) Busy(n int) { l.mu.Lock(); defer l.mu.Unlock(); l.busy = n }

// Down lets the lab not answer about samples whose name begins with prefix; "" ends it.
func (l *Lab) Down(prefix string) { l.mu.Lock(); defer l.mu.Unlock(); l.down = prefix }

// Calls are the times of all calls.
func (l *Lab) Calls() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.calls...)
}

// Stopped says whether we told the lab to stop a sample.
func (l *Lab) Stopped(sample string) bool { l.mu.Lock(); defer l.mu.Unlock(); return l.stopped[sample] }

func (l *Lab) call(now time.Time, sample string) error {
	l.calls = append(l.calls, now)
	if l.down != "" && strings.HasPrefix(sample, l.down) {
		return errors.New("lab: no answer")
	}
	if l.busy > 0 {
		l.busy--
		return LabBusy{10 * time.Minute}
	}
	return nil
}

func (l *Lab) order(_ context.Context, now time.Time, sample string) (time.Time, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.call(now, sample); err != nil {
		return time.Time{}, err
	}
	if l.orders[sample].IsZero() {
		l.orders[sample] = now.UTC()
	}
	return l.orders[sample], nil
}

func (l *Lab) stop(_ context.Context, now time.Time, sample string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.call(now, sample); err != nil {
		return err
	}
	l.stopped[sample] = true
	return nil
}

func (l *Lab) result(_ context.Context, now time.Time, sample string) (Finding, []byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.call(now, sample); err != nil {
		return Finding{}, nil, err
	}
	f, ok := l.plan[sample]
	if !ok {
		f = Finding{Germinated: 92}
	}
	return f, []byte(fmt.Sprintf("picture of %s", sample)), nil
}
