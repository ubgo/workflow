// Package tzdata puts the time zones into the binary. An app needs it when it has
// schedules in a zone such as "Europe/Berlin" and runs in a container image that
// has no time zone files, as many small images do. There cron.LoadZone fails for
// every zone but UTC.
//
// Import it once, in package main. It has no functions:
//
//	import _ "github.com/ubgo/workflow/cron/tzdata"
//
// It adds about 450 KB to the binary, so it is not imported for you. A host that
// has its own time zone files goes on using them, since they may be newer. It is
// time/tzdata of the standard library.
package tzdata

import _ "time/tzdata" // the time zones themselves
