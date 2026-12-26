// Package errgroup stands in for golang.org/x/sync/errgroup.
package errgroup

type Group struct{}

func (*Group) Go(f func() error) { go func() { _ = f() }() }
func (*Group) Wait() error       { return nil }
