package main

import (
	"context"
	"fmt"
)

// measureInsert times p.jobs starts, after an untimed warm-up.
func (p params) measureInsert(ctx context.Context, enqueue enqueueFunc) (res result, err error) {
	l := p.load(enqueue, nil)
	if _, err := l.put(ctx, p.warm, kindWarm); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	d, err := l.put(ctx, p.jobs, kindTput)
	if err != nil {
		return res, err
	}
	return one(count(p.jobs), count(p.producers), secs(d), num(float64(p.jobs)/d.Seconds(), 0, ""), loads(l0)), nil
}
