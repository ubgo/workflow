package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/update"
)

// replaceBy asks the test of a parcel to stop, since the farm sends other seeds.
var replaceBy = workflow.NewSignal[update.Request[string]]("replace")

// Testing is the test of one parcel.
type Testing struct {
	Lot   string `json:"lot"`
	Round int    `json:"round"`
}

// Tested is what the test says.
type Tested struct {
	Good       bool   `json:"good"`
	ReplacedBy string `json:"replacedBy,omitempty"`
}

// Sample is one sample in the lab. The lot is for the place of its picture.
type Sample struct {
	Lot  string `json:"lot"`
	Name string `json:"name"`
}

// SampleResult is what became of a sample.
type SampleResult struct {
	Good       bool   `json:"good"`
	Stopped    bool   `json:"stopped,omitempty"`
	Spoiled    bool   `json:"spoiled,omitempty"` // three times
	Germinated int    `json:"germinated"`
	Picture    string `json:"picture,omitempty"`
}

const (
	samples     = 3
	goodPercent = 60
	growFor     = 14 * day
)

// runTesting has three samples side by side. Two good ones are enough, two bad ones too.
func (a *App) runTesting(ctx workflow.Ctx, t Testing) (Tested, error) {
	var ins []Sample
	for n := 1; n <= samples; n++ {
		ins = append(ins, Sample{Lot: t.Lot, Name: fmt.Sprintf("%s/r%d-s%d", t.Lot, t.Round, n)})
	}
	group, err := workflow.Spawn(ctx, "samples", a.sample, ins, workflow.ReportEach())
	if err != nil {
		return Tested{}, err
	}
	type step struct {
		ended *workflow.ChildResult[SampleResult]
		by    string
	}
	var out Tested
	ended := map[int]bool{}
	good, bad, broken := 0, 0, 0
	for good < 2 && bad < 2 && len(ended) < samples && out.ReplacedBy == "" {
		s, err := workflow.Select(ctx, "next",
			workflow.On(group.Ended(), func(_ workflow.Ctx, c workflow.ChildResult[SampleResult]) (step, error) {
				return step{ended: &c}, nil
			}),
			workflow.On(replaceBy, func(ctx workflow.Ctx, r update.Request[string]) (step, error) {
				_, err := update.Reply(ctx, r, func(context.Context, string) (bool, error) { return true, nil })
				return step{by: r.Body}, err
			}))
		if err != nil {
			return Tested{}, err
		}
		out.ReplacedBy = s.by
		if s.ended == nil {
			continue
		}
		ended[s.ended.Index] = true
		switch {
		case s.ended.Status != workflow.StatusDone:
			broken++
		case s.ended.Out.Good:
			good++
		default:
			bad++
		}
	}
	if good < 2 && bad < 2 && out.ReplacedBy == "" && broken > 0 {
		return Tested{}, fmt.Errorf("%d samples could not be tested", broken)
	}
	out.Good = good >= 2

	// The samples that still grow are stopped. Each tells the lab itself, so that none orders
	// another try meanwhile. A lab that does not answer for a day holds nobody up longer.
	for n := range ins {
		if !ended[n] {
			if _, err := workflow.Do(ctx, "stop", tell[bool]{a, stopSample}, message[bool]{group.Child(n), true}); err != nil {
				return Tested{}, err
			}
		}
	}
	if _, err := workflow.Wait(ctx, "stopped", group.Done(), workflow.Timeout(day)); err != nil && !errors.Is(err, workflow.ErrTimeout) {
		return Tested{}, err
	}
	return out, nil
}

// runSample grows one sample for 14 days. One that spoils is done again, at most twice.
func (a *App) runSample(ctx workflow.Ctx, s Sample) (SampleResult, error) {
	for try := 1; try <= 3; try++ {
		name := fmt.Sprintf("%s-t%d", s.Name, try)
		ordered, err := workflow.Do(ctx, "order", labAction[string, time.Time]{a, "lab.order", a.orderSample}, name)
		if err != nil {
			return SampleResult{}, err
		}
		// Counted from the order: a run that is mended does not wait for 14 days once more.
		left, err := a.till(ctx, fmt.Sprint("growing-", try), ordered.Add(growFor))
		if err != nil {
			return SampleResult{}, err
		}
		stopped, err := workflow.Select(ctx, "growing",
			workflow.On(stopSample, func(workflow.Ctx, bool) (bool, error) { return true, nil }),
			workflow.OnTimeout(left, func(workflow.Ctx) (bool, error) { return false, nil }))
		if err != nil {
			return SampleResult{}, err
		}
		if stopped {
			_, err := workflow.Do(ctx, "stop", labAction[string, bool]{a, "lab.stop", a.cancelSample}, name)
			return SampleResult{Stopped: true}, err
		}
		res, err := workflow.Do(ctx, "result", labAction[Sample, SampleResult]{a, "lab.result", a.readSample}, Sample{s.Lot, name})
		if err != nil || !res.Spoiled {
			return res, err
		}
	}
	return SampleResult{Spoiled: true}, nil
}

// labAction is one call to the lab. Each try asks the shared limit first, and puts itself
// off when the lab has had its calls. The lab knows a sample by its name, so a call that is
// made twice does the work once.
type labAction[In, Out any] struct {
	a    *App
	name string
	fn   func(ctx context.Context, in In) (Out, error)
}

func (l labAction[In, Out]) Name() string { return l.name }
func (labAction[In, Out]) Keyed() bool    { return true }
func (l labAction[In, Out]) Run(ctx context.Context, in In) (out Out, err error) {
	if err := l.a.limit.TakeOrSnooze(ctx, labBucket, 1); err != nil {
		return out, err
	}
	out, err = l.fn(ctx, in)
	var busy LabBusy
	if errors.As(err, &busy) {
		return out, workflow.RetryAfter(busy.After, err)
	}
	return out, err
}

func (a *App) orderSample(ctx context.Context, name string) (time.Time, error) {
	return a.lab.order(ctx, a.clk.Now(), name)
}

func (a *App) cancelSample(ctx context.Context, name string) (bool, error) {
	return true, a.lab.stop(ctx, a.clk.Now(), name)
}

// readSample gets the finding and keeps the picture beside the database: a flow's history is
// no place for megabytes.
func (a *App) readSample(ctx context.Context, s Sample) (SampleResult, error) {
	f, picture, err := a.lab.result(ctx, a.clk.Now(), s.Name)
	if err != nil {
		return SampleResult{}, err
	}
	dir := a.pictureDir(s.Lot)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return SampleResult{}, err
	}
	path := filepath.Join(dir, strings.ReplaceAll(strings.TrimPrefix(s.Name, s.Lot+"/"), "/", "_")+".png")
	if err := os.WriteFile(path+".part", picture, 0o600); err != nil {
		return SampleResult{}, err
	}
	if err := os.Rename(path+".part", path); err != nil {
		return SampleResult{}, err
	}
	return SampleResult{Good: !f.Spoiled && f.Germinated >= goodPercent, Spoiled: f.Spoiled, Germinated: f.Germinated, Picture: path}, nil
}

// pictureDir is the folder of a lot. A lot's id has one "/", and no other character that a
// path treats specially: see checkID.
func (a *App) pictureDir(lot string) string {
	return filepath.Join(a.cfg.Dir, "pictures", strings.ReplaceAll(lot, "/", "+"))
}

func (a *App) dropPictures(_ context.Context, lot string) (bool, error) {
	return true, os.RemoveAll(a.pictureDir(lot))
}

// askReplace asks whether other seeds may take the place of those in the test. The answer is
// "yes", "too late" or "not now".
func (a *App) askReplace(ctx context.Context, offer, by string) (string, error) {
	var saved string
	err := a.db.QueryRowContext(ctx, `SELECT testing FROM offers WHERE id = ?`, offer).Scan(&saved)
	if err != nil {
		return "", err
	}
	if saved == "" {
		return "not now: no parcel is being tested", nil
	}
	var ref workflow.RunRef
	if err := json.Unmarshal([]byte(saved), &ref); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = update.Ask[string, bool](ctx, a.host(), ref, replaceBy, by)
	if errors.Is(err, update.ErrNoReply) {
		info, infoErr := a.eng.Info(ctx, ref)
		if infoErr == nil && info.Status == workflow.StatusDone {
			return "too late: the test is over", nil
		}
	}
	if err != nil {
		return "", err
	}
	return "yes", nil
}
