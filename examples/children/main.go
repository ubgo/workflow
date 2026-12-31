// Command children shows the ways a flow does several things: branches, one
// child run and a group of them. It is the code of docs/concepts/children.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
)

// Library is where the photos are: a database in a real app.
type Library struct {
	Title  string
	Photos map[string]string // photo id to file
}

// file is a photo's file. A photo nobody uploaded has none, and asking again
// will not help.
func (l *Library) file(id string) (string, error) {
	f, ok := l.Photos[id]
	if !ok {
		return "", workflow.Permanent(fmt.Errorf("photo %s has no file", id))
	}
	return f, nil
}

// snippet:resize
// PhotoID names one photo. It is all a child is given.
type PhotoID struct {
	Album string `json:"album"`
	Photo string `json:"photo"`
}

// Resize makes one thumbnail. It loads the photo itself.
func Resize(lib *Library) workflow.Flow[PhotoID, string] {
	return workflow.Define("photo.resize", func(ctx workflow.Ctx, p PhotoID) (string, error) {
		file, err := workflow.Run(ctx, "load", func(context.Context) (string, error) {
			return lib.file(p.Photo)
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		return workflow.Run(ctx, "thumbnail", func(context.Context) (string, error) {
			return "small-" + file, nil // the real work: seconds, or minutes
		})
	})
}

// snippet:end

// snippet:group
// Album is what Maria uploaded.
type Album struct {
	ID     string   `json:"id"`
	Photos []string `json:"photos"`
}

// ResizeAlbum gives each photo a run of its own and waits for all of them.
func ResizeAlbum(resize workflow.Flow[PhotoID, string]) workflow.Flow[Album, string] {
	return workflow.Define("album.resize", func(ctx workflow.Ctx, a Album) (string, error) {
		ids := make([]PhotoID, len(a.Photos))
		for i, p := range a.Photos {
			ids[i] = PhotoID{Album: a.ID, Photo: p}
		}
		group, err := workflow.Spawn(ctx, "resize", resize, ids)
		if err != nil {
			return "", err
		}
		all, err := workflow.Wait(ctx, "resized", group.Done())
		if err != nil {
			return "", err
		}
		report := fmt.Sprintf("%d ready, %d failed\n", all.Succeeded, all.Failed)
		for _, c := range all.Children {
			report += fmt.Sprintf("  %s: %s%s\n", a.Photos[c.Index], c.Out, c.Err)
		}
		return report, nil
	})
}

// snippet:end

// snippet:branches
// Cover reads two things at the same time and puts them together.
func Cover(lib *Library) workflow.Flow[string, string] {
	return workflow.Define("album.cover", func(ctx workflow.Ctx, album string) (string, error) {
		title := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "title", func(context.Context) (string, error) { return lib.Title, nil })
		})
		photo := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "photo", func(context.Context) (string, error) { return lib.file("p1") })
		})
		t, err := title.Get(ctx)
		if err != nil {
			return "", err
		}
		p, err := photo.Get(ctx)
		if err != nil {
			return "", err
		}
		return t + " on " + p, nil
	})
}

// snippet:end

// snippet:call
// Card makes a postcard of one photo: a child makes the small picture, and the
// parent goes on with its result.
func Card(resize workflow.Flow[PhotoID, string]) workflow.Flow[PhotoID, string] {
	return workflow.Define("card.make", func(ctx workflow.Ctx, p PhotoID) (string, error) {
		small, err := workflow.Call(ctx, "resize", resize, p)
		var child *workflow.RunError
		switch {
		case errors.As(err, &child):
			return "no card: " + child.Error(), nil
		case err != nil:
			return "", err
		}
		return "card with " + small, nil
	})
}

// snippet:end

// snippet:some
// Preview shows the album as soon as two photos are ready.
func Preview(resize workflow.Flow[PhotoID, string]) workflow.Flow[[]PhotoID, string] {
	return workflow.Define("album.preview", func(ctx workflow.Ctx, ids []PhotoID) (string, error) {
		group, err := workflow.Spawn(ctx, "resize", resize, ids, workflow.ReportEach(), workflow.CountsOnly(), workflow.Detach())
		if err != nil {
			return "", err
		}
		ready := 0
		for range group.Size() {
			c, err := workflow.Wait(ctx, "one", group.Ended())
			if err != nil {
				return "", err
			}
			if c.Status == workflow.StatusDone {
				ready++
			}
			if ready == 2 {
				return "two photos are ready", nil
			}
		}
		return "too few photos", nil
	})
}

// snippet:end

// snippet:print
// Printed says that the print shop is done.
var Printed = workflow.NewSignal[string]("printed")

// Print waits for the print shop, which may take weeks.
var Print = workflow.Define("poster.print", func(ctx workflow.Ctx, p PhotoID) (string, error) {
	return workflow.Wait(ctx, "printed", Printed, workflow.Timeout(60*24*time.Hour))
}, workflow.Accepts(Printed))

// Poster waits three days for the poster. After that it tells the customer it
// will take longer, and the print goes on.
var Poster = workflow.Define("poster.order", func(ctx workflow.Ctx, p PhotoID) (string, error) {
	number, err := workflow.Call(ctx, "print", Print, p, workflow.Timeout(72*time.Hour), workflow.Detach())
	if errors.Is(err, workflow.ErrTimeout) {
		return "your poster takes longer", nil
	}
	return "your poster is ready: " + number, err
})

// snippet:end

// ErrNoCourier says that no courier goes to the address.
var ErrNoCourier = errors.New("no courier goes there")

// codes let ErrNoCourier be found in a saved error, on every pass and in the parent.
var codes = workflow.NewErrorCodes().MustRegister("shop/no-courier", ErrNoCourier)

// Shop takes the money and sends parcels.
type Shop struct {
	Couriers map[string]bool // the towns they go to
	Till     []string        // what came in and went out
	seen     map[string]bool // the keys of the requests
}

// isNew stands for the other side of a request, which does the work of a key once.
func (s *Shop) isNew(ctx context.Context) (bool, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return false, errors.New("called outside a flow, so there is no key")
	}
	if s.seen == nil {
		s.seen = map[string]bool{}
	}
	first := !s.seen[key]
	s.seen[key] = true
	return first, nil
}

// Pay is an action: it takes the money for a parcel ("charge"), or gives it back ("refund").
type Pay struct {
	shop *Shop
	what string
}

func (p Pay) Name() string { return "bank." + p.what }
func (Pay) Keyed() bool    { return true }

// Run implements workflow.Action.
func (p Pay) Run(ctx context.Context, town string) (bool, error) {
	first, err := p.shop.isNew(ctx)
	if first {
		p.shop.Till = append(p.shop.Till, p.what)
	}
	return true, err
}

// Ship is an action: it hands a parcel to the courier.
type Ship struct{ shop *Shop }

func (Ship) Name() string { return "courier.ship" }
func (Ship) Keyed() bool  { return true }

// Run implements workflow.Action.
func (a Ship) Run(ctx context.Context, town string) (string, error) {
	if !a.shop.Couriers[town] {
		return "", workflow.Permanent(fmt.Errorf("%s: %w", town, ErrNoCourier))
	}
	_, err := a.shop.isNew(ctx)
	return "on its way to " + town, err
}

// owed is for a refund: the money is owed until it is back.
var owed = workflow.Retry(workflow.RetryPolicy{Attempts: 10, Initial: time.Second, Max: time.Minute})

// snippet:parcel
// Parcel is paid first and sent then.
func Parcel(s *Shop) workflow.Flow[string, string] {
	return workflow.Define("parcel.send", func(ctx workflow.Ctx, town string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", Pay{s, "charge"}, town); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", Ship{s}, town) // with no courier there: Permanent(ErrNoCourier)
	})
}

// Order lets the customer collect the parcel, and pay at the counter, when it cannot
// be sent.
func Order(s *Shop, parcel workflow.Flow[string, string]) workflow.Flow[string, string] {
	return workflow.Define("order.place", func(ctx workflow.Ctx, town string) (string, error) {
		sent, err := workflow.Call(ctx, "parcel", parcel, town)
		switch {
		case err == nil:
			return sent, nil
		case workflow.IsPermanent(err): // the child did nothing, or gave all of it back
		case errors.Is(err, ErrNoCourier): // a clear no, but the child was paid: first the money
			paid, _ := workflow.LastCall(ctx)
			if _, rerr := workflow.Do(workflow.Compensating(ctx, paid), "refund", Pay{s, "refund"}, town, owed); rerr != nil {
				return "", errors.Join(err, rerr)
			}
		default: // nobody knows
			return "", err
		}
		return "collect it at the counter: " + err.Error(), nil
	})
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	lib := &Library{Title: "Summer", Photos: map[string]string{"p1": "beach.jpg", "p2": "boat.jpg"}}
	resize := Resize(lib)

	dir, err := os.MkdirTemp("", "children")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	// snippet:group-run
	// The library has files for p1 and p2, and none for p3.
	album := Album{ID: "summer", Photos: []string{"p1", "p2", "p3"}}
	saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("summer")}
	out, err := workflow.RunInline(ctx, ResizeAlbum(resize), album, saved...)
	if err != nil {
		return err
	}
	fmt.Fprint(w, out)
	// snippet:end

	// snippet:again
	lib.Photos["p3"] = "dog.jpg" // Maria uploads the lost file
	again := append(saved, workflow.ResetFrom("resize#0"))
	if out, err = workflow.RunInline(ctx, ResizeAlbum(resize), album, again...); err != nil {
		return err
	}
	fmt.Fprint(w, out)
	// snippet:end
	delete(lib.Photos, "p3")

	if out, err = workflow.RunInline(ctx, Cover(lib), "summer"); err != nil {
		return err
	}
	fmt.Fprintln(w, out)

	// snippet:call-run
	for _, photo := range []string{"p1", "p3"} {
		out, err := workflow.RunInline(ctx, Card(resize), PhotoID{Album: "summer", Photo: photo})
		if err != nil {
			return err
		}
		fmt.Fprintln(w, out)
	}
	// snippet:end

	// snippet:order-run
	shop := &Shop{Couriers: map[string]bool{"Bergen": true}}
	for _, town := range []string{"Bergen", "Undredal"} {
		out, err := workflow.RunInline(ctx, Order(shop, Parcel(shop)), town, workflow.WithErrors(codes))
		if err != nil {
			return err
		}
		fmt.Fprintln(w, out, shop.Till)
	}
	// snippet:end

	if out, err = workflow.RunInline(ctx, Preview(resize), []PhotoID{{"summer", "p1"}, {"summer", "p3"}, {"summer", "p2"}}); err != nil {
		return err
	}
	fmt.Fprintln(w, out)

	friday := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	if out, err = workflow.RunInline(ctx, Poster, PhotoID{Album: "summer", Photo: "p1"}, workflow.Clock(friday)); err != nil {
		return err
	}
	fmt.Fprintln(w, out)
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
