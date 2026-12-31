package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Benchmarks measure wall-clock time, so this file reads time.Now
// directly: there is no scheduling decision here for an injected clock to
// make testable, only durations to report.

// Phases a job belongs to.
const (
	kindWarm = "warm" // warm-up job: counted, not timed
	kindTput = "tput" // throughput job: counted towards the phase's end
	kindLat  = "lat"  // latency probe: its pickup time is one sample
)

// msg is every job's input: the same JSON for every system, padded to the
// configured size so each one moves the same bytes.
type msg struct {
	T   int64  `json:"t"`   // enqueue time, Unix nanoseconds, taken just before the enqueue call
	K   string `json:"k"`   // phase
	N   int    `json:"n"`   // sequence number within the phase
	Pad string `json:"pad"` // filler up to the payload size
}

// Kind implements river.JobArgs.
func (msg) Kind() string { return "bench" }

// padded returns m padded so its JSON is size bytes (when it is shorter).
func padded(m msg, size int) msg {
	b, _ := json.Marshal(m)
	if extra := size - len(b); extra > 0 {
		m.Pad = strings.Repeat("x", extra)
	}
	return m
}

// enqueueFunc puts one job on the system's queue.
type enqueueFunc func(ctx context.Context, m msg) error

// recorder is the job body's side of a run: it counts deliveries per phase
// and hands latency probes back to the probing loop.
type recorder struct {
	mu       sync.Mutex
	tputSeen []bool
	tputDone int
	tputDups int
	tputLast time.Time
	tputAll  chan struct{}

	warm atomic.Int64
	lat  chan time.Duration
	bad  atomic.Int64
}

func newRecorder(jobs int) *recorder {
	return &recorder{tputSeen: make([]bool, jobs), tputAll: make(chan struct{}), lat: make(chan time.Duration, 1)}
}

// handle is what every job body calls once it starts.
func (r *recorder) handle(m msg) {
	now := time.Now()
	switch m.K {
	case kindWarm:
		r.warm.Add(1)
	case kindLat:
		select {
		case r.lat <- now.Sub(time.Unix(0, m.T)):
		default: // a duplicate delivery of a probe already answered
		}
	case kindTput:
		r.mu.Lock()
		defer r.mu.Unlock()
		if m.N < 0 || m.N >= len(r.tputSeen) {
			r.bad.Add(1)
			return
		}
		if r.tputSeen[m.N] {
			r.tputDups++
			return
		}
		r.tputSeen[m.N] = true
		r.tputDone++
		r.tputLast = now
		if r.tputDone == len(r.tputSeen) {
			close(r.tputAll)
		}
	default:
		r.bad.Add(1)
	}
}

// load puts jobs on one system and times them.
type load struct {
	enqueue   enqueueFunc
	rec       *recorder // what the job bodies tell; nil when no worker runs
	producers int       // goroutines enqueuing
	size      int       // bytes of a payload
	warm      int       // untimed jobs first
	timeout   time.Duration
}

// warmupProducers enqueue the warm-up whatever -producers says.
const warmupProducers = 4

// put enqueues jobs 0..n-1 of phase kind and returns how long it took.
func (l load) put(ctx context.Context, n int, kind string) (time.Duration, error) {
	tmpl := padded(msg{T: time.Now().UnixNano(), K: kind, N: n}, l.size)
	var (
		next    atomic.Int64
		wg      sync.WaitGroup
		errOnce sync.Once
		firstEr error
	)
	start := time.Now()
	for range l.producers {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n || ctx.Err() != nil {
					return
				}
				m := tmpl
				m.N = i
				if err := l.enqueue(ctx, m); err != nil {
					errOnce.Do(func() { firstEr = fmt.Errorf("job %d: %w", i, err) })
					return
				}
			}
		})
	}
	wg.Wait()
	d := time.Since(start)
	if firstEr == nil {
		firstEr = ctx.Err()
	}
	return d, firstEr
}

// warmup runs the untimed jobs and waits for them, so pools, statements and
// worker goroutines exist before timing starts.
func (l load) warmup(ctx context.Context) error {
	first := l
	first.producers = warmupProducers
	if _, err := first.put(ctx, l.warm, kindWarm); err != nil {
		return fmt.Errorf("warm-up: %w", err)
	}
	deadline := time.Now().Add(l.timeout)
	for l.rec.warm.Load() < int64(l.warm) {
		if time.Now().After(deadline) {
			return fmt.Errorf("warm-up: %d of %d warm-up jobs ran within %s", l.rec.warm.Load(), l.warm, l.timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

// e2eResult is the end-to-end phase's numbers.
type e2eResult struct {
	EnqueuePerS float64
	E2EPerS     float64
	Dups        int
	Took        time.Duration // first enqueue to the last body's start
}

// throughput enqueues n jobs while the workers run, then waits for every one
// to reach its body: first enqueue to last body start.
func (l load) throughput(ctx context.Context, n int) (e2eResult, error) {
	rec := l.rec
	var res e2eResult
	start := time.Now()
	enq, err := l.put(ctx, n, kindTput)
	if err != nil {
		return res, err
	}
	res.EnqueuePerS = float64(n) / enq.Seconds()
	select {
	case <-rec.tputAll:
	case <-time.After(l.timeout):
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return res, fmt.Errorf("%d of %d jobs ran within %s", rec.tputDone, n, l.timeout)
	case <-ctx.Done():
		return res, ctx.Err()
	}
	rec.mu.Lock()
	res.Took = rec.tputLast.Sub(start)
	res.E2EPerS = float64(n) / res.Took.Seconds()
	res.Dups = rec.tputDups
	rec.mu.Unlock()
	return res, nil
}

// latResult is the pickup latency of sequential probes.
type latResult struct{ P50, P95, P99, Max time.Duration }

// latency enqueues probes one at a time on an otherwise idle system and
// measures enqueue to body start. Each probe waits a different pause first
// (spread over [gap, gap+span)), so probes land at every phase of a polling
// worker's interval.
func (l load) latency(ctx context.Context, probes int, gap, span time.Duration) (latResult, error) {
	var res latResult
	samples := make([]time.Duration, 0, probes)
	for i := range probes {
		g := gap
		if span > 0 && probes > 1 {
			g += span * time.Duration(i*37%probes) / time.Duration(probes)
		}
		time.Sleep(g)
		m := padded(msg{T: time.Now().UnixNano(), K: kindLat, N: i}, l.size)
		m.T = time.Now().UnixNano()
		if err := l.enqueue(ctx, m); err != nil {
			return res, fmt.Errorf("probe %d: %w", i, err)
		}
		select {
		case d := <-l.rec.lat:
			samples = append(samples, d)
		case <-time.After(l.timeout):
			return res, fmt.Errorf("probe %d did not run within %s", i, l.timeout)
		case <-ctx.Done():
			return res, ctx.Err()
		}
	}
	if len(samples) == 0 {
		return res, errors.New("no latency samples")
	}
	slices.Sort(samples)
	return latResult{
		P50: percentile(samples, 50),
		P95: percentile(samples, 95),
		P99: percentile(samples, 99),
		Max: samples[len(samples)-1],
	}, nil
}

// percentile is the nearest-rank percentile of sorted samples.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := max((p*len(sorted)+99)/100, 1)
	return sorted[rank-1]
}
