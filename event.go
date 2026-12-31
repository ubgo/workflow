package workflow

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/ubgo/workflow/journal"
)

// EventOption is an option of Event.
type EventOption interface{ eventOpt(*eventSettings) }

type eventSettings struct{ attrs []slog.Attr }

type eventFunc func(*eventSettings)

func (f eventFunc) eventOpt(s *eventSettings) { f(s) }

// Attrs adds attributes to an Event.
func Attrs(attrs ...slog.Attr) EventOption {
	return eventFunc(func(s *eventSettings) { s.attrs = append(s.attrs, attrs...) })
}

// Event saves a line in the run's history once: "spend refused: budget used
// up". Before a Wait it says what a person is asked.
func Event(ctx Ctx, id, msg string, opts ...EventOption) error {
	var s eventSettings
	for _, o := range opts {
		o.eventOpt(&s)
	}
	line := journal.EventLine{Msg: msg, Attrs: attrMap(s.attrs)}
	b, err := encodeResult(line)
	if err != nil {
		if !errors.Is(err, ErrSecret) {
			err = fmt.Errorf("%w: event %s: %w", ErrMisuse, id, err)
		}
		return misuse(ctx, err)
	}
	m, err := resolveCall(ctx, call{id: id, kind: journal.KindEvent})
	if err != nil {
		return err
	}
	p := m.sc.p
	if m.found {
		return nil
	}
	now, err := p.clock()
	if err != nil {
		return err
	}
	if b, err = p.seal(m.key, journal.PayloadOutput, b, 0); err != nil {
		return p.halt(p.interruptedOr(err))
	}
	return p.put(journal.Record{
		Key:      m.key,
		ID:       id,
		Kind:     journal.KindEvent,
		Status:   journal.StatusDone,
		Definite: true,
		Attempt:  p.run.Attempt,
		Output:   b,
		Started:  now,
		Ended:    now,
	})
}

func attrMap(attrs []slog.Attr) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	m := make(map[string]any, len(attrs))
	for _, a := range attrs {
		if v := a.Value.Resolve(); v.Kind() == slog.KindGroup {
			m[a.Key] = attrMap(v.Group())
		} else {
			m[a.Key] = v.Any()
		}
	}
	return m
}
