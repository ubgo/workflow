package journal

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Store is an InlineStore over a Table: the rules of a journal, written once.
type Store struct {
	t   Table
	opt StoreOptions

	mu   sync.Mutex
	live map[RunID]string // the runs a pass of this process holds, by its lease's token
}

// StoreOptions are what a Store asks of the code around it.
type StoreOptions struct {
	// Now is the store's clock. Signals that come without a time get it, and so do the
	// refunds and the ends of passes, which are compared with each other. With nil a signal
	// gets the wall clock's time, and the others the time the host sent, so use nil only where
	// one machine has the store. See ClockTx too.
	Now func() time.Time
	// Exclusive says a Begin only reaches the Store when no other holder of
	// the run is alive (the file store takes a lock file first), so an
	// operator may take a run its dead worker left running.
	Exclusive bool

	stamps bool // Now was given: refunds and the ends of passes are timed by it too, not by the host's clock
}

// NewStore returns the store that keeps its runs in t.
func NewStore(t Table, opt StoreOptions) *Store {
	opt.stamps = opt.Now != nil
	if opt.Now == nil {
		opt.Now = time.Now
	}
	return &Store{t: t, opt: opt, live: map[RunID]string{}}
}

// isHeld reports whether a pass of this process holds the run.
func (s *Store) isHeld(run RunID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.live[run]
	return ok
}

// hold notes the lease a pass of this process took.
func (s *Store) hold(run RunID, lease Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live[run] = lease.Token
}

// release ends a hold, when the lease is the one this process holds.
func (s *Store) release(run RunID, lease Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live[run] == lease.Token {
		delete(s.live, run)
	}
}

// Forget drops what this Store knows of the passes of its process, as a new
// process knows nothing of them: a run one of them left running is then taken
// over by the next Begin. A test of a worker that stalls or dies uses it.
func (s *Store) Forget() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.live)
}

// find returns a run or ErrNotFound.
func find(tx Tx, id RunID) (*RunState, error) {
	st, err := tx.Run(id)
	if err == nil && st == nil {
		err = fmt.Errorf("%w: run %s", ErrNotFound, id)
	}
	return st, err
}

// Snapshot implements Journal.
func (s *Store) Snapshot(ctx context.Context, run RunID) (Snapshot, error) {
	var out Snapshot
	err := s.t.Update(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		out = Snapshot{Records: st.records(), Declines: maps.Clone(st.Declines)}
		return nil
	})
	return out, err
}

// records are the current records and kept signals, in Seq order.
func (st *RunState) records() []Record {
	out := make([]Record, 0, len(st.Calls)+len(st.Signals))
	for _, s := range st.Calls {
		out = append(out, s.Record)
	}
	for _, s := range st.Signals {
		out = append(out, s.Record)
	}
	sortBySeq(out)
	return out
}

func sortBySeq(recs []Record) {
	slices.SortFunc(recs, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
}

// Put implements Journal.
func (s *Store) Put(ctx context.Context, run RunID, lease Lease, recs ...Record) error {
	return s.t.Update(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		if !st.isLeasedBy(lease) {
			return ErrLeaseLost
		}
		if st.Calls == nil {
			st.Calls = map[string]*Stored{}
		}
		for _, r := range recs { // before the first change
			if r.Took != "" && !st.hasSignal(r.Took) {
				return fmt.Errorf("%w (%w): run %s: %s takes the signal %s", ErrWithdrawn, ErrLeaseLost, run, r.Key, r.Took)
			}
		}
		was := st.size()
		for _, r := range recs {
			input := r.Input
			old := st.Calls[r.Key]
			if old != nil {
				r.Seq = old.Record.Seq
				if input == nil {
					input = old.Input
				}
			} else {
				st.Seq++
				r.Seq = st.Seq
			}
			s.stamp(&r, old)
			st.Calls[r.Key] = st.stored(r, input)
		}
		if is := st.size(); is.isLong() && !was.isLong() {
			st.note(s.opt.Now(), fmt.Sprintf("the history is getting long: %d records, %d bytes of results. "+
				"Every pass reads all of it, and a run stops at its limit (%d records, without the signals, or %d bytes, unless the host set another). "+
				"Run the work in child runs, or continue as new",
				is.records, is.bytes, DefaultMaxRecords, DefaultMaxBytes))
		}
		return nil
	})
}

// stamp gives a call with an effect the time of the store's clock at which it was first
// saved, and a compensation that is over the time at which that was first saved. These
// times are compared with each other and with when runs ended, so all are read from one
// clock, not from the host's.
func (s *Store) stamp(r *Record, old *Stored) {
	if !s.opt.stamps || !r.isEffect() && r.Kind != KindSpawn {
		return
	}
	own := r.Compensates != "" || r.Kind == KindCall || r.Kind == KindSpawn // its start is the store's too
	switch {
	case r.Status == StatusRetry && r.Started.IsZero() && r.Tries == 0 && r.Snoozes == 0:
		r.Kept = time.Time{} // put back by a pass whose action never ran: its start does not count
	case old != nil && !old.Record.Kept.IsZero():
		r.Kept = old.Record.Kept
		if own {
			r.Started = old.Record.Started
		}
	default:
		r.Kept = s.opt.Now()
		if own {
			r.Started = r.Kept
		}
	}
	if r.Compensates == "" || r.Ended.IsZero() {
		return
	}
	r.Ended = s.opt.Now()
	if old != nil && old.Record.hasSameEnd(*r) {
		r.Ended = old.Record.Ended // saved a second time
	}
}

// hasSameEnd reports whether r and o are one call after one and the same try.
func (r Record) hasSameEnd(o Record) bool {
	return !r.Ended.IsZero() && r.Status == o.Status && r.Attempt == o.Attempt && r.Tries == o.Tries
}

// A history of this size gets a line on the run's page: one more call costs
// about 40 ms on Postgres, and the run's time grows with the square of its
// length.
const (
	longRecords = 2_000
	longBytes   = 4 << 20
)

// size is what every pass of a run reads.
type size struct {
	records int
	bytes   int64
}

func (z size) isLong() bool { return z.records >= longRecords || z.bytes >= longBytes }

func (st *RunState) size() size {
	z := size{records: len(st.Calls) + len(st.Signals)}
	for _, c := range st.Calls {
		z.bytes += int64(len(c.Record.Output))
	}
	return z
}

// hasSignal reports whether the run still holds a signal.
func (st *RunState) hasSignal(key string) bool {
	return slices.ContainsFunc(st.Signals, func(s *Stored) bool { return s.Record.Key == key })
}

// Input implements Journal.
func (s *Store) Input(ctx context.Context, run RunID, key string) ([]byte, error) {
	var out []byte
	err := s.t.Update(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		c := st.Calls[key]
		if c == nil {
			return fmt.Errorf("%w: record %s of run %s", ErrNotFound, key, run)
		}
		out = c.Input
		return nil
	})
	return out, err
}

// View implements InlineStore.
func (s *Store) View(ctx context.Context, run RunID) (View, error) {
	var out View
	err := s.t.Update(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		out = st.view()
		return nil
	})
	return out, err
}

func (st *RunState) view() View {
	v := View{
		Run:           st.Run,
		Flow:          st.Flow,
		Key:           st.Key,
		Label:         st.Label,
		Labels:        maps.Clone(st.Labels),
		Dry:           st.Dry,
		Status:        st.Status,
		Pin:           st.Pin,
		Version:       st.Version,
		PrevPin:       st.PrevPin,
		Instance:      st.Instance,
		FirstInstance: st.FirstInstance,
		Generation:    st.Generation,
		Attempt:       st.Attempt,
		Attempts:      slices.Clone(st.Attempts),
		KeyHash:       st.KeyHash,
		StartInput:    st.StartInput,
		StartCodec:    st.StartCodec,
		StartFP:       st.StartFP,
		Input:         st.Input,
		InputCodec:    st.InputCodec,
		OutputCodec:   st.OutputCodec,
		Writer:        st.Writer,
		Output:        st.Output,
		Err:           st.Err,
		Anchor:        st.Anchor,
		DueAt:         st.DueAt,
		NeedsKey:      slices.Clone(st.NeedsKey),
		Waits:         slices.Clone(st.Waits),
		Progress:      st.Progress,
		ProgressCodec: st.ProgressCodec,
		Created:       st.Created,
		UndoOf:        st.UndoOf,
		Undone:        st.Undone.clone(),
		changedBy:     st.ChangedBy,
		Ended:         st.Ended,
		LastPass:      st.LastPass,
		CancelAsked:   st.CancelAsked,
		Accepted:      maps.Clone(st.Accepted),
		TimeoutFrom:   st.TimeoutFrom,
		BodyTries:     st.BodyTries,
		BodyDefinite:  st.BodyDefinite,
		BodyErrs:      slices.Clone(st.BodyErrs),
		Declines:      maps.Clone(st.Declines),
		Children:      slices.Clone(st.Children),
		Records:       st.records(),
		Inputs:        map[string][]byte{},
		Page:          slices.Clone(st.Page),
		LetGo:         st.LetGo,
	}
	if st.Parent != nil {
		p := *st.Parent
		v.Parent = &p
	}
	v.BodyKey, v.BodyEnd = st.bodyOutcome()
	v.BodyKeyed, v.BodyTwice = st.BodyKeyed && !st.BodyUnsure, st.BodyTwice
	for k, c := range st.Calls {
		if c.Input != nil {
			v.Inputs[k] = c.Input
		}
	}
	for _, p := range st.Past {
		v.Past = append(v.Past, p.stretch())
	}
	return v
}

// Begin implements RunLock.
func (s *Store) Begin(ctx context.Context, req BeginRequest) (b Begun, err error) {
	defer func() {
		if v := recover(); v != nil { // the host's Tx panicked: never leave the run held by this process
			if b.Lease != (Lease{}) {
				s.release(req.Run, b.Lease)
			}
			panic(v)
		}
	}()
	changes, err := s.change(ctx, func(tx Tx) error {
		if b.Lease != (Lease{}) { // a store may try its write again: nothing the last try took was written
			s.release(req.Run, b.Lease)
		}
		b = Begun{}
		req := req // what one try of the write finds is not for the next
		st, err := tx.Run(req.Run)
		if err != nil {
			return err
		}
		if req.Operator {
			b, err = s.takeForOperator(tx, st, req)
			return err
		}
		if st != nil {
			if err := st.checkSame(req); err != nil {
				return err
			}
		} else if err := findPruned(tx, &req); err != nil {
			return err
		}
		switch {
		case req.Parent != nil:
			c, err := startChild(tx, st, req)
			if err != nil {
				return err
			}
			if c.b.Unstarted || c.b.Stopping {
				b = c.b
				return nil
			}
			st = c.st
		case st == nil:
			st = newRun(req)
			if err := tx.Create(st); err != nil {
				return err
			}
		}
		b, err = s.takeForPass(tx, st, req)
		return err
	})
	if err != nil && b.Lease != (Lease{}) {
		s.release(req.Run, b.Lease) // the write did not happen
	}
	b.Changes = changes
	return b, err
}

// takeForOperator gives a run to an operator, for a change and not for a pass: it is never made,
// resumed or judged due here. A request with Undone marks the run and takes none. st is nil when
// there is none.
func (s *Store) takeForOperator(tx Tx, st *RunState, req BeginRequest) (Begun, error) {
	if st == nil {
		return Begun{}, fmt.Errorf("%w: run %s", ErrNotFound, req.Run)
	}
	if req.InputFP != "" {
		if err := st.checkSame(req); err != nil {
			return Begun{}, err
		}
		if !Takes(st.Pin, req.Version, req.UpgradeFrom) { // before the reset it asks for, which a refusal after it would leave behind
			return Begun{}, pinnedError(st, req)
		}
	}
	if req.Undone != nil {
		now, err := passEnd(tx, req.Now)
		if err != nil {
			return Begun{}, err
		}
		if err := st.markUndone(req.Undone, now); err != nil {
			return Begun{}, err
		}
		return st.begun(), nil
	}
	if st.Status == RunRunning && !s.opt.Exclusive {
		return Begun{}, fmt.Errorf("%w: run %s is running: cancel it, or wait for it to park", ErrLeaseLost, st.Run)
	}
	if st.Status == RunRunning { // no pass of this process has it: its worker is dead
		if err := st.noteDeadPass(tx, req.Now); err != nil {
			return Begun{}, err
		}
	}
	st.Operator = true
	return st.giveLease(), nil
}

// takeForPass gives a run to a pass, or answers without a lease when it stopped
// or is not due. The order is the rule: a root run that another inline
// pass of this process holds is refused before anything else, a cancel its dead
// worker never saw comes before its status is looked at, and its version before a
// resume.
func (s *Store) takeForPass(tx Tx, st *RunState, req BeginRequest) (Begun, error) {
	// A live pass of this process has it: a second pass would run its calls beside
	// the first.
	if st.Status == RunRunning && req.Inline && req.Parent == nil && s.isHeld(st.Run) {
		return Begun{}, fmt.Errorf("%w: run %s is running in this process: wait for its pass to end", ErrLeaseLost, st.Run)
	}
	if st.Status == RunRunning && st.CancelAsked { // its worker died before it saw the request
		if err := st.noteDeadPass(tx, req.Now); err != nil {
			return Begun{}, err
		}
		st.Token++ // a worker that only stalled writes nothing on the run it lost
		if err := end(tx, st, RunCancelled, req.Now); err != nil {
			return Begun{}, err
		}
	}
	again := st.Status == RunQueued // not one that stopped, which goes on over what it saved
	resumes := req.Resume && (st.Status == RunFailed || st.Status == RunChanged)
	if st.Status.Stopped() && !resumes {
		return st.begun(), nil
	}
	if !Takes(st.Pin, req.Version, req.UpgradeFrom) { // before the resume, so a refusal changes nothing
		return Begun{}, pinnedError(st, req)
	}
	if resumes {
		if err := resume(tx, st, req.Now); err != nil {
			return Begun{}, err
		}
	}
	notYet := st.Held || st.BodyTries+st.BodySnoozes > 0 // given back for later, or a job between tries
	if st.Status == RunQueued && notYet && st.DueAt.After(req.Now) && !req.Overdue {
		return st.begun(), nil
	}
	if err := st.reclaim(tx, again, req.Now); err != nil {
		return Begun{}, err
	}
	if st.BodyNew = st.BodyStarted.IsZero(); st.BodyNew {
		st.BodyStarted = req.Now
	}
	st.startPass()
	b := st.giveLease()
	if req.Inline {
		s.hold(req.Run, b.Lease) // in the same write as the check above, so two passes of this process never both take it
	}
	return b, nil
}

func pinnedError(st *RunState, req BeginRequest) error {
	return fmt.Errorf("%w: run %s is on version %d, this body is version %d", ErrPinned, st.Run, st.Pin, req.Version)
}

// newRun is the run of a request, pinned to its version.
func newRun(req BeginRequest) *RunState {
	first := NewInstanceID()
	return &RunState{
		StateIdentity: StateIdentity{
			Run:           req.Run,
			Flow:          req.Flow,
			Key:           req.Key,
			Label:         req.Label,
			Labels:        maps.Clone(req.Labels),
			Dry:           req.Dry,
			StartInput:    req.Input,
			StartFP:       req.InputFP,
			StartWriter:   req.Writer,
			StartCodec:    req.Codec,
			KeyHash:       req.KeyHash,
			FirstInstance: first,
			Created:       req.Now,
			UndoOf:        req.UndoOf,
		},
		StateGeneration: StateGeneration{
			Instance:   first,
			Generation: 1,
			Input:      req.Input,
			InputCodec: req.Codec,
			Writer:     req.Writer,
			Pin:        req.Version,
			Version:    req.Version,
		},
		StateAttempt:  StateAttempt{Attempt: 1, TimeoutFrom: req.Now},
		StateStanding: StateStanding{Status: RunQueued},
		StateFamily:   StateFamily{Parent: req.Parent},
	}
}

// checkSame refuses a request that names this run but is not it.
func (st *RunState) checkSame(req BeginRequest) error {
	switch {
	case st.Flow != req.Flow:
		return fmt.Errorf("%w: run %s is a run of flow %s, not %s", ErrMisuse, st.Run, st.Flow, req.Flow)
	case st.Dry != req.Dry:
		return fmt.Errorf("%w: run %s: a dry run and a real run are never the same run", ErrMisuse, st.Run)
	case req.Parent == nil && st.StartFP != req.InputFP && !bytes.Equal(st.StartInput, req.Input):
		return fmt.Errorf("%w (run %s)", ErrKeyConflict, st.Run)
	}
	return nil
}

// giveLease gives the run to one holder; any older lease is stale from here on.
// The step to its token is random: a database that lost its last commit (a
// failover to a replica that lagged, a restore) gives the run out again from
// the token before, and the holder of the lost lease must not hold the new one
// too.
func (st *RunState) giveLease() Begun {
	st.Token += 1 + rand.Int64N(1<<32)
	b := st.begun()
	b.Lease = Lease{Token: strconv.FormatInt(st.Token, 10)}
	return b
}

func (st *RunState) begun() Begun {
	var last *SavedError
	if n := len(st.BodyErrs); n > 0 && st.BodyTries+st.BodySnoozes > 0 { // of this attempt: the errors outlive a reset
		e := st.BodyErrs[n-1]
		last = &e
	}
	return Begun{
		GivesBack:     st.givesBack(),
		Owed:          st.owed(),
		Stood:         st.stood(),
		StoodPruned:   st.mayHaveStoodPruned(),
		BodyErr:       last,
		BodyCut:       st.BodyCut,
		Status:        st.Status,
		DueAt:         st.DueAt,
		Count:         len(st.Calls) + len(st.Signals),
		Declines:      maps.Clone(st.Declines),
		Instance:      st.Instance,
		FirstInstance: st.FirstInstance,
		Generation:    st.Generation,
		Attempt:       st.Attempt,
		Pin:           st.Pin,
		Version:       st.Version,
		PrevPin:       st.PrevPin,
		KeyHash:       st.KeyHash,
		Input:         st.Input,
		Codec:         st.InputCodec,
		Writer:        st.Writer,
		OutputCodec:   st.OutputCodec,
		Dry:           st.Dry,
		Labels:        maps.Clone(st.Labels),
		BodyTries:     st.BodyTries,
		BodySnoozes:   st.BodySnoozes,
		BodyReclaims:  st.BodyReclaims,
		SlowWrites:    st.SlowWrites,
		BodyStarted:   st.BodyStarted,
		TimeoutFrom:   st.TimeoutFrom,
		Key:           st.Key,
		KeepDone:      st.KeepDone,
		DropSignals:   st.DropSignals,
		Output:        st.Output,
		Err:           st.Err,
	}
}

// reclaim counts what a dead holder left running, and clears the events of a
// job's earlier try: the next try writes its own.
func (st *RunState) reclaim(tx Tx, again bool, now time.Time) error {
	crashed := st.Status == RunRunning
	if crashed {
		for k, c := range st.Calls {
			if c.Record.Status == StatusRunning {
				r := c.Record
				r.Reclaims++
				st.Calls[k] = st.stored(r, c.Input)
			}
		}
	}
	if !st.isPlainJob() {
		return nil
	}
	if crashed {
		st.BodyReclaims++
		if err := st.noteDeadPass(tx, now); err != nil {
			return err
		}
	}
	if len(st.Calls) > 0 && (crashed || again) {
		var moved []*Stored
		for _, c := range st.Calls {
			moved = append(moved, c)
		}
		st.archive(moved, nil)
		st.Calls = nil
	}
	return nil
}

// Deliver implements Journal.
func (s *Store) Deliver(ctx context.Context, run RunID, sig Record) ([]Change, error) {
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		now := s.opt.Now()
		if sig.At.IsZero() {
			sig.At = now
		}
		return st.deliver(sig, now)
	})
}

// deliver keeps one signal. An answer to one wait is kept for that wait only (asksFor).
// A delivery of the library's own whose record is no longer current goes to the history of
// the attempt that made the record, never to a wait. One to a pruned generation changes
// nothing. A run that waits is due at now at the latest: the time of a signal is its
// sender's word, and one that lies ahead must not let the run sleep past its own deadline.
func (st *RunState) deliver(sig Record, now time.Time) error {
	if sig.DeliveryID != "" && st.hasDelivery(sig.DeliveryID) {
		return nil
	}
	addr, internal := AddressOf(sig.ID)
	if st.Status.Ended() && !internal {
		return fmt.Errorf("%w: run %s", ErrRunEnded, st.Run)
	}
	if strings.HasPrefix(sig.DeliveryID, answerPrefix) {
		if !st.asksFor(sig) {
			return fmt.Errorf("%w (run %s)", ErrNotWaiting, st.Run)
		}
		sig.Offered = true // it came after its wait was reached, also when the sender's clock is behind
	}
	late := internal && (st.Status == RunCancelled || st.openCall(addr) == nil) // a done run may be reset, and its open group read again
	of := st.generationOf(addr.Instance)
	if late && of == 0 { // pruned: nobody reads what reaches it now
		return nil
	}
	var past *PastState
	if late {
		if past = st.stretchFor(addr.Instance, of, addr.Attempt); past.Pruned != nil {
			return nil
		}
	}
	if st.SignalCount == nil {
		st.SignalCount = map[string]int{}
	}
	n := st.SignalCount[sig.ID]
	st.SignalCount[sig.ID]++
	st.Seq++
	sig.Key = SignalKey(sig.ID, n)
	sig.Kind = KindSignal
	sig.Status = StatusDone
	sig.Seq = st.Seq
	sig.Attempt = st.Attempt
	kept := st.stored(sig, nil)
	if late {
		past.Records = append(past.Records, kept)
		if sig.DeliveryID != "" {
			past.Delivered = append(past.Delivered, sig.DeliveryID)
		}
		return nil
	}
	st.remember(sig.DeliveryID)
	st.Signals = append(st.Signals, kept)
	switch st.Status {
	case RunWaiting:
		if sig.At.Before(now) {
			now = sig.At
		}
		st.due(now)
	case RunRunning:
		st.Wake = true
	}
	return nil
}

// asksFor reports whether the run waits now at the very wait that an answer names in its
// delivery id (AnswerID), and the answer came before the deadline. After it, the wait
// would leave the answer to the next one of the same signal.
func (st *RunState) asksFor(answer Record) bool {
	return st.Status == RunWaiting && slices.ContainsFunc(st.Waits, func(w Waiting) bool {
		return w.Signal == answer.ID && answer.DeliveryID == AnswerID(st.Instance, st.Attempt, w.Key) &&
			(w.Until.IsZero() || answer.At.Before(w.Until))
	})
}

// generationOf is the generation an instance id names; 0 when unknown.
func (st *RunState) generationOf(instance string) int {
	if instance == st.Instance {
		return st.Generation
	}
	for _, p := range st.Past {
		if p.Instance == instance {
			return p.Generation
		}
	}
	return 0
}

var _ InlineStore = (*Store)(nil)
