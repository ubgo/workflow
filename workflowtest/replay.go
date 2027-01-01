package workflowtest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// History is one saved run: what a store's View shows, as a JSON file.
type History = journal.View

// Divergence is one history the current code no longer replays the same way.
type Divergence struct {
	Flow   string         // the flow's name
	Run    workflow.RunID // the run whose history it is
	Pin    int            // the version the run is pinned to
	Reason string         // the first difference
}

// String names the flow, the version and the difference.
func (d Divergence) String() string {
	return fmt.Sprintf("%s v%d: the history of %s: %s", d.Flow, d.Pin, d.Run, d.Reason)
}

// ReplayOption is an option of Replay and ReplayDir.
type ReplayOption interface{ replayOpt(*replaySettings) }

type replaySettings struct {
	codes *workflow.ErrorCodes
	codec workflow.Codec
	order journal.BranchOrder
	note  func(string)
	// sameCode says that the code which made the history replays it, as Check does. A
	// failed run is then held to its end too: new code may do something else about a
	// failure, the same code may not.
	sameCode bool
}

// ErrorsOption is what Errors returns: an option of Replay, ReplayDir and
// Check.
type ErrorsOption struct{ codes *workflow.ErrorCodes }

// Errors gives the host's error codes, so a body that branches on a
// registered error takes the branch it took in production.
func Errors(codes *workflow.ErrorCodes) ErrorsOption { return ErrorsOption{codes} }

func (o ErrorsOption) replayOpt(s *replaySettings) { s.codes = o.codes }
func (o ErrorsOption) checkOpt(s *checkSettings)   { s.codes = o.codes }

// CodecOption is what Codec returns: an option of Replay and ReplayDir.
type CodecOption struct{ codec workflow.Codec }

// Codec gives the host's codec, for histories that are not saved as JSON.
func Codec(c workflow.Codec) CodecOption { return CodecOption{c} }

func (o CodecOption) replayOpt(s *replaySettings) { s.codec = o.codec }

// open is the plain JSON of a run's saved bytes.
func (s replaySettings) open(ctx context.Context, h History, codec string, what journal.Payload, b []byte) ([]byte, error) {
	switch {
	case codec == "" || codec == journal.JSONCodec:
		return b, nil
	case s.codec == nil || s.codec.Name() != codec:
		return nil, &journal.MissingKeyError{Need: journal.NeedCodec(codec)}
	}
	var plain json.RawMessage
	err := s.codec.Unmarshal(ctx, workflow.CodecInfo{Run: h.Run, RunKey: h.Key, Flow: h.Flow, Payload: what, Labels: h.Labels}, b, &plain)
	return plain, err
}

// Replay runs saved histories against the current code: each on the body that
// a worker with defs would take for its version, over saved results only, so no action runs and nothing
// is written. A plain job's body is not run, since its work is in it: for a
// history that saved no call, Replay checks only that a body serves its version
// and reads its input. It returns the histories a deploy of this code would
// stop, or whose version the change should have bumped:
//
//   - no body serves the history's version, or defs has one version twice;
//   - the code makes a call the history has not got while it still holds
//     others, leaves a saved call unreached, or makes another one in its place
//     (another kind, action, signal, child flow or input);
//   - a done run would make a call it never made: a change to a version's calls
//     needs a new version, even one added at the end;
//   - a saved input, result or signal does not decode into today's type.
//
// The runs of package undo are in the store too, under the flow undo.FlowName. That flow is
// not yours to give in defs, so leave them out: else each is returned as one that no body
// serves, which says nothing of your deploy.
//
// A failed run is compared up to the call it failed on, in whatever order its branches run.
// What it did after that call is not compared, since code may do something else about a
// failure. What a body returns after its last saved call is never compared.
//
// A replay has no list of the compensations that a run owes from its earlier
// attempts, nor those attempts, so code that no longer makes an owed refund
// passes the replay and stops in production as changed.
func Replay(ctx context.Context, defs []workflow.Definition, histories []History, opts ...ReplayOption) []Divergence {
	var set replaySettings
	for _, o := range opts {
		if o != nil {
			o.replayOpt(&set)
		}
	}
	var out []Divergence
	for _, h := range histories {
		if why := replayOne(ctx, defs, h, set); why != "" {
			out = append(out, Divergence{Flow: h.Flow, Run: h.Run, Pin: h.Pin, Reason: why})
		}
	}
	return out
}

// bodyFor is the body that a worker with defs would run a run of the flow on, or why there
// is none.
func bodyFor(defs []workflow.Definition, flow string, pin int) (d workflow.Definition, why string) {
	bodies := map[int]workflow.Definition{}
	for _, d := range defs {
		if d.Name() != flow {
			continue
		}
		if bodies[d.Version()] != nil {
			return nil, fmt.Sprintf("version %d is given twice, which a worker refuses: give each version once", d.Version())
		}
		bodies[d.Version()] = d
	}
	v, ok := journal.BodyFor(pin, func(yield func(int, int) bool) {
		for v, d := range bodies {
			if !yield(v, d.UpgradeFrom()) {
				return
			}
		}
	})
	if !ok {
		return nil, fmt.Sprintf("no body serves version %d: keep it registered until its runs are gone", pin)
	}
	return bodies[v], ""
}

func replayOne(ctx context.Context, defs []workflow.Definition, h History, set replaySettings) string {
	d, why := bodyFor(defs, h.Flow, h.Pin)
	if why != "" {
		return why
	}
	for _, r := range h.Untaken() {
		if _, own := journal.AddressOf(r.ID); own || h.Status.Ended() {
			continue
		}
		b, err := set.open(ctx, h, r.OutputCodec(), journal.PayloadSignal, r.Output)
		if err != nil {
			return fmt.Sprintf("kept %s: %v", r.Key, err)
		}
		if err := d.CheckSignal(r.ID, b); err != nil && !errors.Is(err, workflow.ErrUnknownSignal) { // one the body does not accept is never read
			return fmt.Sprintf("kept %s: %v", r.Key, err)
		}
	}
	if h.Status == journal.RunContinued && h.InputCodec == "" && len(h.Input) == 0 {
		return fmt.Sprintf("generation %d ended in ContinueAsNew and its input is not kept: only a run's last generation can be replayed", h.Generation)
	}
	input, err := set.open(ctx, h, h.InputCodec, journal.PayloadInput, h.Input)
	if err != nil {
		return fmt.Sprintf("the run's input: %v", err)
	}
	for _, next := range defs { // a newer body that takes the run's next generation must read this one's input
		if next.Name() == h.Flow && journal.NextPin(h.Pin, next.Version(), next.ContinueFrom()) != h.Pin {
			if err := next.CheckInput(input); err != nil {
				return fmt.Sprintf("version %d says ContinueFrom(%d) and cannot read it: %v", next.Version(), next.ContinueFrom(), err)
			}
		}
	}
	if !slices.ContainsFunc(h.Records, journal.Record.RunsOrWaits) {
		if err := d.CheckInput(input); err != nil {
			return err.Error()
		}
		return ""
	}
	limits := journal.Limits{Records: 99_999, Bytes: 1 << 40}
	if set.sameCode {
		limits = journal.Limits{} // those of the run, or one that failed for its many records would now make one more
	}
	if h.Status == journal.RunFailed && h.Anchor != "" && !set.sameCode {
		h = upToFailure(h)
	}
	res := d.Pass(ctx, journal.PassRequest{
		Run:             h.Run,
		Lease:           journal.Lease{Token: "replay"},
		Journal:         frozen{h},
		Now:             lastTime(h),
		Replay:          true,
		Branches:        set.order,
		CheckGoroutines: true,
		Codes:           set.codes,
		Codec:           set.codec,
		DryRun:          h.Dry,
		Limits:          limits,
		Begun: journal.Begun{
			GivesBack:     h.GivesBack(),
			Key:           h.Key,
			Codec:         h.InputCodec,
			Count:         len(h.Records),
			Declines:      h.Declines,
			Instance:      h.Instance,
			FirstInstance: h.FirstInstance,
			Generation:    h.Generation,
			Attempt:       h.Attempt,
			Pin:           h.Pin,
			Version:       h.Version,
			PrevPin:       h.PrevPin,
			KeyHash:       h.KeyHash,
			Input:         h.Input,
			Writer:        h.Writer,
			Dry:           h.Dry,
			Labels:        h.Labels,
			Tick:          h.Tick,
			BodyTries:     h.BodyTries,
		},
	})
	return compare(ctx, h, res, set)
}

// compare says how a replay differs from its history, "" when it does not.
func compare(ctx context.Context, h History, res journal.PassResult, set replaySettings) string {
	if res.End == journal.PassLost { // a check that did not happen must not pass
		return fmt.Sprintf("the replay could not run: %v", res.Err)
	}
	failed := h.Status == journal.RunFailed
	if failed && h.Anchor != "" && !set.sameCode {
		return compareFailed(h, res)
	}
	word, closed := "done", h.Status == journal.RunDone || h.Status == journal.RunContinued // no later pass makes another call
	if failed && set.sameCode {
		word, closed = "failed", true
	}
	switch res.End {
	case journal.PassChanged:
		return res.Err.Error()
	case journal.PassReplayed:
		var end *journal.ReplayEnd
		if errors.As(res.Err, &end) && closed && end.Kind != journal.KindBody {
			return fmt.Sprintf("the %s run made no call %s (%s), which the code now makes: a change to the calls of a version needs a new version", word, end.Key, end.Kind)
		}
		return ""
	case journal.PassWaiting:
		if closed {
			return "the run is " + word + ", and the code now waits at " + res.Reached[len(res.Reached)-1]
		}
		return ""
	case journal.PassFailed:
		if failed && h.Anchor != "" { // only the same code comes here: it failed so before
			break
		}
		if errors.Is(res.Err, workflow.ErrMisuse) || errors.Is(res.Err, workflow.ErrUnknownSignal) {
			return res.Err.Error()
		}
	}
	if closed && set.note != nil {
		if res.Continue != nil {
			res.Output, res.Codec = res.Continue.Input, res.Continue.Codec
		}
		if was, now := string(h.Status), string(res.End); was != now {
			set.note(fmt.Sprintf("%s v%d: %s run %s would now end %s: %v", h.Flow, h.Pin, word, h.Run, now, res.Err))
		} else if !set.sameJSON(ctx, h, res) {
			set.note(fmt.Sprintf("%s v%d: done run %s now returns another output", h.Flow, h.Pin, h.Run))
		}
	}
	return ""
}

// upToFailure is a failed run up to the call it failed on, with every signal. What the body did
// about the failure is free to change: a reset from that call sends it to history. So the
// replay has none of it: a call there is a new one, which ends the replay, and only after
// every call before it was made and compared, in whichever order the branches run.
func upToFailure(h History) History {
	i := slices.IndexFunc(h.Records, func(r journal.Record) bool { return r.Key == h.Anchor })
	if i < 0 {
		return h
	}
	last := h.Records[i].Seq
	h.Records = slices.DeleteFunc(slices.Clone(h.Records), func(r journal.Record) bool {
		return r.Kind != journal.KindSignal && r.Seq > last
	})
	return h
}

// compareFailed holds the replay of a failed run to its history, which upToFailure cut: every
// call in it has to be made again as it was.
func compareFailed(h History, res journal.PassResult) string {
	if res.End == journal.PassChanged {
		return res.Err.Error()
	}
	for _, r := range h.Records {
		if r.Kind == journal.KindSignal || slices.Contains(res.Reached, r.Key) {
			continue
		}
		if res.Err != nil {
			return res.Err.Error()
		}
		return "saved call " + r.Key + " is no longer made"
	}
	return ""
}

func (s replaySettings) sameJSON(ctx context.Context, h History, res journal.PassResult) bool {
	what := journal.PayloadOutput
	if h.Status == journal.RunContinued {
		what = journal.PayloadInput
	}
	a, errA := s.open(ctx, h, h.OutputCodec, what, h.Output)
	b, errB := s.open(ctx, h, res.Codec, what, res.Output)
	if errA != nil || errB != nil {
		return false
	}
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return bytes.Equal(a, b)
	}
	ja, errA := json.Marshal(x)
	jb, errB := json.Marshal(y)
	return errA == nil && errB == nil && bytes.Equal(ja, jb)
}

// lastTime is the latest moment the history names.
func lastTime(h History) time.Time {
	t := h.Created
	for _, r := range h.Records {
		for _, x := range []time.Time{r.At, r.Ended, r.WakeAt} {
			if x.After(t) {
				t = x
			}
		}
	}
	if t.IsZero() {
		t = time.Unix(1, 0)
	}
	return t
}

// frozen is a history as a journal that takes no write.
type frozen struct{ h History }

var errFrozen = errors.New("workflowtest: a replay writes nothing")

func (f frozen) Snapshot(context.Context, journal.RunID) (journal.Snapshot, error) {
	return journal.Snapshot{Records: f.h.Records, Declines: f.h.Declines}, nil
}

func (f frozen) Put(context.Context, journal.RunID, journal.Lease, ...journal.Record) error {
	return errFrozen
}

func (f frozen) Reset(context.Context, journal.RunID, journal.Lease, journal.ResetRequest) ([]journal.Change, error) {
	return nil, errFrozen
}

func (f frozen) Deliver(context.Context, journal.RunID, journal.Record) ([]journal.Change, error) {
	return nil, errFrozen
}

func (f frozen) Input(_ context.Context, _ journal.RunID, key string) ([]byte, error) {
	if b, ok := f.h.Inputs[key]; ok {
		return b, nil
	}
	return nil, workflow.ErrNotFound
}

// ReplayDir is the replay gate, a required step before a release, as one line
// of a test:
//
//	func TestReplayGate(t *testing.T) {
//		workflowtest.ReplayDir(t, "testdata/histories", app.Flows(), workflowtest.Errors(app.ErrorCodes))
//	}
//
// It replays every *.json history under dir against the bodies the release
// registers and fails the test for each one that diverges. An empty folder
// fails too: a gate that checks nothing must not pass.
func ReplayDir(t TB, dir string, defs []workflow.Definition, opts ...ReplayOption) {
	t.Helper()
	hs, err := LoadHistories(dir)
	if err != nil {
		t.Fatalf("replay gate: %v", err)
		return
	}
	if len(hs) == 0 {
		t.Fatalf("replay gate: no histories in %s: export them from production, or save them with Check and SaveHistory", dir)
		return
	}
	opts = append(opts, noteOption(func(s string) { t.Logf("replay gate, a note: %s", s) }))
	for _, d := range Replay(context.Background(), defs, hs, opts...) {
		t.Errorf("replay gate: %s", d)
	}
}

type noteOption func(string)

func (o noteOption) replayOpt(s *replaySettings) { s.note = o }

// LoadHistories reads every *.json history under dir, in the order of their
// names.
func LoadHistories(dir string) ([]History, error) {
	var out []History
	err := filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var h History
		if err := json.Unmarshal(b, &h); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		out = append(out, h)
		return nil
	})
	return out, err
}

// WriteHistory writes one history into dir, named by its flow, version and
// instance id, so two stores' runs of one name never overwrite each other. The
// run's older attempts are left out: a replay never reads them.
//
// The file has the real input and results of the run, so only the user who runs
// this can read it: it has the mode 0600, and a new dir 0700. Look at it before
// you commit it.
func WriteHistory(dir string, h History) error {
	return writeHistory(dir, string(h.Instance), h, os.O_TRUNC)
}

// savePath is WriteHistory under a name that is the same each time the same
// input takes the same path, and it keeps the file that has the name.
func savePath(dir string, h History) error {
	var calls []string
	for _, r := range h.Records {
		calls = append(calls, fmt.Sprintf("%s %s %s %s", r.Kind, r.Key, r.Action, r.Status))
	}
	slices.Sort(calls) // branches end in any order
	name := fmt.Sprintf("%s %d %s\n%s", h.StartFP, h.Generation, h.Status, strings.Join(calls, "\n"))
	if h.Instance != "" { // a child's end is a record that names the run's instance, which is random
		name = strings.ReplaceAll(name, string(h.Instance), "")
	}
	path := sha256.Sum256([]byte(name))
	err := writeHistory(dir, hex.EncodeToString(path[:8]), h, os.O_EXCL)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	return err
}

func writeHistory(dir, name string, h History, how int) error {
	h.Past, h.Page = nil, nil
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file := filepath.Join(dir, hostkit.HistoryFile(h, name))
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|how, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(b, '\n'))
	if err = errors.Join(err, f.Close()); err != nil {
		return errors.Join(err, os.Remove(file)) // half a history would be kept as the saved one
	}
	return nil
}
