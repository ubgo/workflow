package journal

import (
	"strconv"
	"strings"
)

// Address names one record of one stretch of a run: the generation (by its
// instance id), the attempt that made the record, and the record's key. Every
// delivery the library makes to a run on its own behalf (a child's end, a
// group's Done) carries one, and is taken only while that record is current,
// so an end of an old attempt is never read by a new one.
type Address struct {
	Instance string // the instance id of the generation
	Attempt  int    // the run's attempt that made the record, from 1
	Key      string // the key of the record, "pay#0"
}

// String is "<instance>@a<attempt>/<id>#<n>".
func (a Address) String() string {
	return a.Instance + "@a" + strconv.Itoa(a.Attempt) + "/" + a.Key
}

// ParseAddress is String backwards; false for a text that is no address.
func ParseAddress(s string) (Address, bool) {
	inst, rest, ok := strings.Cut(s, "@a")
	if !ok || inst == "" {
		return Address{}, false
	}
	n, key, ok := strings.Cut(rest, "/")
	if !ok || key == "" {
		return Address{}, false
	}
	attempt, err := strconv.Atoi(n)
	if err != nil || attempt < 1 || strconv.Itoa(attempt) != n {
		return Address{}, false
	}
	return Address{Instance: inst, Attempt: attempt, Key: key}, true
}

const (
	endPrefix   = "~end/"
	groupPrefix = "~group/"
	endedPrefix = "~ended/"
	keptPrefix  = "~in/"

	answerPrefix = "~answer/"
)

// EndSignal is the reserved signal that carries a Call child's end.
func (a Address) EndSignal() string { return endPrefix + a.String() }

// GroupSignal is the reserved signal a Spawn's group sends once.
func (a Address) GroupSignal() string { return groupPrefix + a.String() }

// EndedSignal is the reserved signal sent per child with ReportEach.
func (a Address) EndedSignal() string { return endedPrefix + a.String() }

// AddressOf returns the record a reserved signal is addressed to, and false
// for a signal from outside.
func AddressOf(signal string) (Address, bool) {
	for _, p := range []string{endPrefix, groupPrefix, endedPrefix} {
		if s, ok := strings.CutPrefix(signal, p); ok {
			return ParseAddress(s)
		}
	}
	return Address{}, false
}

// DoneDelivery is the delivery id of a group's Done.
func (a Address) DoneDelivery() string { return a.String() + "~done" }

// deliveryFrom is the one delivery id form of an internal delivery: the
// address of the record that asked, "~", and what sent it. It carries the
// child's own instance and attempt, so an end of a later attempt of the child
// is a new delivery and a redelivery of the same end is dropped.
func (a Address) deliveryFrom(what string, child RunID, instance string, attempt int) string {
	return a.String() + "~" + what + "/" + string(child) + "/" + instance + "@a" + strconv.Itoa(attempt)
}

// AnswerID is the delivery id of an answer to one wait: the wait with this key, in this
// generation (View.Instance) and attempt (View.Attempt) of its run. Take the three from
// one read, the one that showed the question to a person, and give the answer the id as
// Record.DeliveryID, or as the ID of a workflow.Delivery.
//
// A signal with such an id is kept only while the run waits at that very wait. A second
// answer to it is dropped with no error. Any other one gets ErrNotWaiting: it came after
// the deadline, or the run waits somewhere else by now. Without the id, a late answer is
// kept for the next wait of the same signal, which asks something else.
func AnswerID(instance string, attempt int, key string) string {
	return answerPrefix + instance + "/" + strconv.Itoa(attempt) + "/" + key
}

// SignalKey is the record key of the n-th kept signal of a name.
func SignalKey(name string, n int) string { return keptPrefix + name + "#" + strconv.Itoa(n) }

// SignalName is the signal a kept record's key names.
func SignalName(key string) string {
	s := strings.TrimPrefix(key, keptPrefix)
	if i := strings.LastIndexByte(s, '#'); i >= 0 {
		return s[:i]
	}
	return s
}

// WithDecline is a request's or child's key after n definite declines, or resets that
// asked for a new key: the identity itself while n is 0, else "~d<n>" after it, before a
// Call child's "~call/<flow>".
func WithDecline(identity string, n int) string {
	if n <= 0 {
		return identity
	}
	d := "~d" + strconv.Itoa(n)
	if i := strings.Index(identity, callMark); i >= 0 {
		return identity[:i] + d + identity[i:]
	}
	return identity + d
}

const callMark = "~call/"

// CallChild is a Call child's identity for the request the call makes.
func CallChild(request, flow string) string { return request + callMark + flow }
