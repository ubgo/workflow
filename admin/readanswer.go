package admin

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// lateMessage answers a read whose time was over.
const lateMessage = "the read took longer than it may: the store is slow or away"

// readAnswer writes the answer of a read, unless the read's time is over by
// then. Many reads make up a page, and some of them take an error for a no: a
// run that cannot be read is not shown, an Authorize that fails refuses. Once
// the time is over all of them fail, and the page would say what is not so (no
// runs, a run you may not see), so an error goes out in its place, whatever
// the route wanted to answer.
type readAnswer struct {
	http.ResponseWriter
	ctx   context.Context
	late  func() // told once when the time was over; not when the client has left
	begun bool
	drop  bool // the route's body does not go out
}

func (a *readAnswer) WriteHeader(status int) {
	if a.begun {
		return
	}
	a.begun = true
	err := a.ctx.Err()
	if end, ok := a.ctx.Deadline(); ok && err == nil && !time.Now().Before(end) {
		err = context.DeadlineExceeded // its timer comes a little late, and a connection with the same deadline has failed by then
	}
	if err == nil {
		a.ResponseWriter.WriteHeader(status)
		return
	}
	a.drop = true
	if errors.Is(err, context.DeadlineExceeded) {
		a.late()
	}
	for _, k := range []string{"Location", "Content-Length", "ETag"} {
		a.Header().Del(k)
	}
	writeError(a.ResponseWriter, http.StatusGatewayTimeout, CodeTimeout, lateMessage)
}

func (a *readAnswer) Write(b []byte) (int, error) {
	a.WriteHeader(http.StatusOK)
	if a.drop {
		return len(b), nil
	}
	return a.ResponseWriter.Write(b)
}
