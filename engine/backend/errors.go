package backend

import "errors"

// ErrTooSlow is in the error of a write that carried so much that it did not get through
// in the time it had, while the database answered others. To send it again helps only on a
// faster line or with a longer lease. A backend never returns it for an outage: a write
// that failed because the database did not answer may well get through later. A backend
// that cannot tell the two apart leaves it out, and so does one whose write may have
// waited for a lock, as a Create of a run whose key another transaction is starting.
var ErrTooSlow = errors.New("the write is too big for the time it had")
