package reference

import (
	"context"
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
}

// Resize makes one thumbnail: a plain job, retried as a whole, at most fifty
// of one album at a time.
func Resize(thumbnail func(ctx context.Context, p Photo) (string, error)) workflow.Flow[Photo, string] {
	return workflow.Define("photo.resize", func(ctx workflow.Ctx, p Photo) (string, error) {
		return thumbnail(ctx, p)
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second})).LimitBy(50, func(p Photo) string { return "album:" + p.Album })
}

// ResizeAlbum resizes every photo of an album, each in a run of its own. Its
// own history is three records, whatever the number of photos.
func ResizeAlbum(resize workflow.Flow[Photo, string], photos func(ctx context.Context, album string) ([]Photo, error)) workflow.Flow[string, Summary] {
	return workflow.Define("album.resize", func(ctx workflow.Ctx, album string) (Summary, error) {
		list, err := workflow.Run(ctx, "list", func(ctx context.Context) ([]Photo, error) { return photos(ctx, album) }, workflow.ReadOnly())
		if err != nil {
			return Summary{}, err
		}
		group, err := workflow.Spawn(ctx, "resize", resize, list)
		if err != nil {
			return Summary{}, err
		}
		done, err := workflow.Wait(ctx, "resized", group.Done())
		return Summary{Thumbs: done.Succeeded, Failed: done.Failed}, err
	})
}

// Range is a report's day; the zero one means the day before the tick.
type Range struct {
	Day time.Time `json:"day,omitzero"`
}

// Nightly makes yesterday's report. It takes the day from the tick that
// started the run, never from the clock, and reads it in zone: a tick is in
// UTC, and at 02:00 in Tokyo the day in UTC is still the one before.
func Nightly(s *Shop, zone *time.Location) workflow.Flow[Range, string] {
	upload := service(s, "reports.upload", func(day string, _ int) string { return "report-" + day })
	return workflow.Define("report.nightly", func(ctx workflow.Ctx, r Range) (string, error) {
		if r.Day.IsZero() {
			r.Day = workflow.Info(ctx).Tick.In(zone).AddDate(0, 0, -1)
		}
		return workflow.Do(ctx, "upload", upload, r.Day.Format(time.DateOnly))
	})
}

// NightlySchedule runs it at 02:00 in the zone. After an outage of up to six
// hours one run catches up, and a slow report never overlaps the next.
func NightlySchedule(fl workflow.Flow[Range, string], zone *time.Location) workflow.ScheduleDef {
	return workflow.Schedule(fl, "nightly", at2(zone), Range{},
		workflow.Misfire(workflow.FireOnce, 6*time.Hour), workflow.SkipIfRunning())
}

func at2(zone *time.Location) cron.Spec {
	return cron.Spec{Expr: cron.DailyAt("02:00").MustExpr(), Loc: zone}
}
