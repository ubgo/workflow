package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Every key this library makes is built in this file and nowhere else; the
// address of a record and the delivery ids made from it are
// journal.Address's, because stores read them back.
//
// Two rules hold for all of them. A key handed outside is built from the
// smallest identity that names one unit of work, never from a larger value
// that contains it, so changing one item moves only that item's key. And
// positions match while identities key: a position ("charge#0") finds a saved
// record inside one attempt and never enters a key.
//
//	position               <id>#<n>                 n: the id's earlier uses by the root goroutine
//	a Do's CallKey         <instance>/<id>~h<h>#<k>[~d<j>]
//	a Run's CallKey        <instance>/<id>~a<attempt>
//	a job's body key       <instance>/~body[~d<j>]
//	a Call child           <instance>/<id>~h<h>#<k>[~d<j>]~call/<flow>
//	a Spawn child          <instance>/<id>/spawn/<h_i>#<k>[~d<j>]
//	a start inside a call  <CallKey>/start/<flow>/<h>#0
//	the signal of a start  <CallKey>/signal/<signal>/<h>#0   h: of the flow, the start's key and the payload
//	a send inside a call   <CallKey>/send/<signal>/<h>#<k>   h: of the run it goes to and the payload
//	a schedule's tick      ~schedule/<name>/<tick, UTC, RFC 3339>
//	a schedule's slot      ~schedule/<flow>/<name>
//	a later generation     i_<sha256(<first instance>/g<N>/<h>), 32 hex digits>
//
// h is the first 16 hex digits of the run's key hash of the canonical input,
// k how many equal requests came before (of a send: that the host took), j how many definite declines the
// request had. An id cannot hold "#", "/" or "~", so every form reads back one
// way only.

const (
	maxIDLen   = 128 // an id, a signal name, a flow name
	maxRunKey  = 255 // a run key or delivery id an author gives
	idPunct    = "._-:@+="
	hashDigits = 16 // of a hash inside a key
)

func isIDByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte(idPunct, c) >= 0
}

// validID checks an author's id; what names it in the message ("id", "signal
// name", "flow name").
func validID(what, id string) error {
	switch {
	case id == "":
		return fmt.Errorf("%w: empty %s", ErrMisuse, what)
	case len(id) > maxIDLen:
		return fmt.Errorf("%w: %s %.20q... is %d bytes, the limit is %d", ErrMisuse, what, id, len(id), maxIDLen)
	}
	for i := 0; i < len(id); i++ {
		if !isIDByte(id[i]) {
			return fmt.Errorf("%w: %s %q has %q at byte %d: use letters, digits and %q (an id names the call site; data goes in the input)", ErrMisuse, what, id, id[i], i, idPunct)
		}
	}
	return nil
}

// validRunKey checks a run key or delivery id an author gives: the id rules
// plus "/", up to 255 bytes, never the form of a run id. Every key the
// library makes holds "#" or "~", so no author key can look like one.
func validRunKey(what, k string) error {
	switch {
	case k == "":
		return fmt.Errorf("%w: empty %s", ErrMisuse, what)
	case len(k) > maxRunKey:
		return fmt.Errorf("%w: %s %.20q... is %d bytes, the limit is %d", ErrMisuse, what, k, len(k), maxRunKey)
	case isRunIDForm(k):
		return fmt.Errorf("%w: %s %q has the form of a run id", ErrMisuse, what, k)
	}
	for i := 0; i < len(k); i++ {
		if k[i] != '/' && !isIDByte(k[i]) {
			return fmt.Errorf("%w: %s %q has %q at byte %d: use letters, digits, \"/\" and %q", ErrMisuse, what, k, k[i], i, idPunct)
		}
	}
	return nil
}

// validRunID checks a run id a caller names: a run key, or an id the library
// made, which names that run.
func validRunID(id RunID) error {
	if isRunIDForm(string(id)) {
		return nil
	}
	return validRunKey("run id", string(id))
}

// isRunIDForm reports whether k is "r_" and 32 hex digits.
func isRunIDForm(k string) bool {
	if len(k) != 34 || k[:2] != "r_" {
		return false
	}
	return strings.Trim(k[2:], "0123456789abcdef") == ""
}

// positionKey is a call's key in its run's history.
func positionKey(id string, n int) string { return id + "#" + strconv.Itoa(n) }

// requestKey is the identity of a Do, or of the request a Call makes.
func requestKey(instance, id, hash string, k int) string {
	return instance + "/" + id + "~h" + hash + "#" + strconv.Itoa(k)
}

// runCallKey is a Run's CallKey: it has no input to name its request, so it
// carries the attempt that made the record.
func runCallKey(instance, id string, attempt int) string {
	return instance + "/" + id + "~a" + strconv.Itoa(attempt)
}

// spawnItemKey is the identity of a Spawn's child for one item.
func spawnItemKey(instance, id, itemHash string, k int) string {
	return instance + "/" + id + "/spawn/" + itemHash + "#" + strconv.Itoa(k)
}

// derivedKey is the key of a start, or the delivery id of a send, made inside a
// call: what is "start", "send" or "signal", name the flow or the signal.
func derivedKey(callKey, what, name, hash string, k int) string {
	return callKey + "/" + what + "/" + name + "/" + hash + "#" + strconv.Itoa(k)
}

// scheduleKey is the run key of one tick. It holds no flow: run keys are
// unique per flow.
func scheduleKey(name string, tick time.Time) string {
	return "~schedule/" + name + "/" + tick.UTC().Format(time.RFC3339)
}

// scheduleSlot is the limit key of a schedule's SkipIfRunning. Limit keys are
// shared by every flow, so it names the flow.
func scheduleSlot(flow, name string) string { return "~schedule/" + flow + "/" + name }

// generationInstance is the instance id of generation n of a run: the same
// whenever that generation is reached with the same input, another otherwise.
func generationInstance(first string, n int, inputHash string) string {
	h := sha256.Sum256([]byte(first + "/g" + strconv.Itoa(n) + "/" + inputHash))
	return "i_" + hex.EncodeToString(h[:16])
}

// inlineChildID is the run id of a child under RunInline: the same whenever
// its parent asks for the same child, in the one form run ids have. A run key
// belongs to one flow, so the id says both.
func inlineChildID(flow, key string) RunID {
	h := sha256.Sum256([]byte("inline child " + flow + " " + key))
	return RunID("r_" + hex.EncodeToString(h[:16]))
}

// bodyKey is a plain job's body key after its declines.
func bodyKey(instance string, declines map[string]int) string {
	k := journal.BodyKey(instance)
	return journal.WithDecline(k, declines[k])
}
