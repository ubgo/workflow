package reference

import (
	"context"
	"errors"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

// Photo is one picture of an album.
type Photo struct {
	Album string `json:"album"`
	URL   string `json:"url"`
}

// Summary says how a resize went.
type Summary struct {
	Thumbs int `json:"thumbs"`
	Failed int `json:"failed"`
	// FailedURLs names the photos that got no thumbnail.
	FailedURLs []string `json:"failed_urls,omitempty"`
}

// Resize makes one thumbnail: a plain job, retried as a whole, at most fifty
// of one album at a time. A thumbnail that takes over a minute is a failed try.
func Resize(thumbnail func(ctx context.Context, p Photo) (string, error)) workflow.Flow[Photo, string] {
	return workflow.Define("photo.resize", func(ctx workflow.Ctx, p Photo) (string, error) {
		within, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return thumbnail(within, p)
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second})).LimitBy(50, func(p Photo) string { return "album:" + p.Album })
}

// ResizeAlbum resizes every photo of an album, each in a run of its own. Its
// own history is three records, whatever the number of photos.
func ResizeAlbum(resize workflow.Flow[Photo, string], photos func(ctx context.Context, album string) ([]Photo, error)) workflow.Flow[string, Summary] {
	return workflow.Define("album.resize", func(ctx workflow.Ctx, album string) (Summary, error) {
		list, err := workflow.Run(ctx, "list", func(ctx context.Context) ([]Photo, error) { return photos(ctx, album) }, workflow.ReadOnly(), inTime)
		if err != nil {
			return Summary{}, err
		}
		group, err := workflow.Spawn(ctx, "resize", resize, list)
		if err != nil {
			return Summary{}, err
		}
		done, err := workflow.Wait(ctx, "resized", group.Done())
		if err != nil {
			return Summary{}, err
		}
		sum := Summary{Thumbs: done.Succeeded, Failed: done.Failed}
		for _, c := range done.Children {
			if c.Status != workflow.StatusDone {
				sum.FailedURLs = append(sum.FailedURLs, list[c.Index].URL)
			}
		}
		return sum, nil
	})
}

// Range is a report's day; the zero one means the day before the tick.
type Range struct {
	Day time.Time `json:"day,omitzero"`
}

// Nightly makes yesterday's report. It takes the day from the tick that
// started the run, never from the clock, and reads it in zone: a tick is in
// UTC, and at 02:00 in Tokyo the day in UTC is still the one before. A run
// started by hand has no tick, so it must name its day.
func Nightly(s *Shop, zone *time.Location) workflow.Flow[Range, string] {
	upload := service(s, "reports.upload", func(day string, _ int) string { return "report-" + day })
	return workflow.Define("report.nightly", func(ctx workflow.Ctx, r Range) (string, error) {
		if r.Day.IsZero() {
			tick := workflow.Info(ctx).Tick
			if tick.IsZero() {
				return "", errNoDay
			}
			r.Day = tick.In(zone).AddDate(0, 0, -1)
		}
		return workflow.Do(ctx, "upload", upload, r.Day.Format(time.DateOnly), inTime)
	})
}

// errNoDay is the answer to a run that nobody told which day it is for.
var errNoDay = workflow.Permanent(errors.New("no day given, and no tick to take it from"))

// NightlySchedule runs it at 02:00 in the zone. After an outage of up to six
// hours one run catches up, and a slow report never overlaps the next. So a
// night can be left out: after a longer outage, or when the report before is
// still running. Start such a day by hand, or take workflow.FireAll when none
// may be missing.
func NightlySchedule(fl workflow.Flow[Range, string], zone *time.Location) workflow.ScheduleDef {
	return workflow.Schedule(fl, "nightly", at2(zone), Range{},
		workflow.Misfire(workflow.FireOnce, 6*time.Hour), workflow.SkipIfRunning())
}

func at2(zone *time.Location) cron.Spec {
	return cron.Spec{Expr: cron.DailyAt("02:00").MustExpr(), Loc: zone}
}
