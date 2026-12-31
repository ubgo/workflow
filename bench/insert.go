package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
)

// insert times plain starts: jobs written from several goroutines while no
// worker runs.
type insert struct {
	common
	jobs int
}

func (s *insert) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	jobsFlag(fs, &s.jobs)
}

func (s *insert) check(env) error {
	return errors.Join(s.common.check(), atLeast(1, "jobs", s.jobs))
}

var insertCols = []string{"jobs", "producers", "time", "jobs/s", "load start / end"}

// measure times the starts, after an untimed warm-up.
func (s *insert) measure(ctx context.Context, enqueue enqueueFunc) (res result, err error) {
	l := s.load(enqueue, nil)
	if _, err := l.put(ctx, s.warm, kindWarm); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	d, err := l.put(ctx, s.jobs, kindTput)
	if err != nil {
		return res, err
	}
	return one(count(s.jobs), count(s.producers), secs(d), num(float64(s.jobs)/d.Seconds(), 0, ""), loads(l0)), nil
}
