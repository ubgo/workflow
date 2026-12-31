package main

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// Shop is the world outside: it prints what it does, and each part of it is
// busy for its first calls. It does the work of one key once.
type Shop struct {
	w    io.Writer
	busy map[string]int
	seen map[string]string
}

func (s *Shop) Mail(_ context.Context, key, to, text string) (string, error) {
	return s.once(key, "mail", "mail to "+to+": "+text, "sent")
}

func (s *Shop) Charge(_ context.Context, key string, cents int64) (string, error) {
	return s.once(key, "bank", fmt.Sprintf("charge %d cents", cents), "ch_1")
}

func (s *Shop) PayBack(_ context.Context, key string, cents int64) (string, error) {
	return s.once(key, "bank", fmt.Sprintf("pay back %d cents", cents), "re_1")
}

func (s *Shop) Ship(_ context.Context, key, order, charge string) (string, error) {
	return s.once(key, "courier", "ship "+order+", paid with "+charge, "parcel-"+order)
}

func (s *Shop) work(part, line, result string) (string, error) {
	if s.busy[part] > 0 {
		s.busy[part]--
		fmt.Fprintf(s.w, "  %s is busy\n", part)
		return "", errors.New(part + " is busy")
	}
	fmt.Fprintf(s.w, "  %s\n", line)
	return result, nil
}

func (s *Shop) once(key, part, line, result string) (string, error) {
	if r, ok := s.seen[key]; ok {
		return r, nil
	}
	r, err := s.work(part, line, result)
	if err == nil {
		if s.seen == nil {
			s.seen = map[string]string{}
		}
		s.seen[key] = r
	}
	return r, err
}
