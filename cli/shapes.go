package cli

import (
	"encoding/json"
	"io"
	"time"
)

// The JSON shapes the admin API answers with, as far as the CLI reads
// them. --json prints the raw answer, so a field missing here is still
// visible there.

type errorJSON struct {
	Message string    `json:"message"`
	Code    string    `json:"code"`
	Try     int       `json:"try"`
	At      time.Time `json:"at"`
}

type runJSON struct {
	ID         string            `json:"id"`
	Flow       string            `json:"flow"`
	Key        string            `json:"key"`
	Status     string            `json:"status"`
	Pin        int               `json:"pin"`
	Version    int               `json:"version"`
	Generation int               `json:"generation"`
	Attempt    int               `json:"attempt"`
	Queue      string            `json:"queue"`
	Labels     map[string]string `json:"labels"`
	DueAt      time.Time         `json:"dueAt"`
	Node       string            `json:"node"`
	WaitingFor string            `json:"waitingFor"`
	Records    int               `json:"records"`
	Parent     string            `json:"parent"`
	ChangedBy  string            `json:"changedBy"`
	Error      *errorJSON        `json:"error"`
	Created    time.Time         `json:"created"`
	Ended      time.Time         `json:"ended"`
}

type pageJSON struct {
	Runs []runJSON `json:"runs"`
	Next string    `json:"next"`
}

type callJSON struct {
	Key     string     `json:"key"`
	Kind    string     `json:"kind"`
	Action  string     `json:"action"`
	Status  string     `json:"status"`
	Unknown bool       `json:"unknown"`
	Unsure  bool       `json:"unsure"`
	Attempt int        `json:"attempt"`
	Child   string     `json:"child"`
	Tries   int        `json:"tries"`
	Error   *errorJSON `json:"error"`
	WakeAt  time.Time  `json:"wakeAt"`
	Ended   time.Time  `json:"ended"`
}

// outcome is the call's status with what the status leaves out: a no that is
// not sure, or an effect that may have happened twice.
func (c callJSON) outcome() string {
	switch {
	case c.Unknown:
		return c.Status + " (may have happened)"
	case c.Unsure && c.Status == "done":
		return c.Status + " (may have happened twice)"
	case c.Unsure:
		return c.Status + " (an earlier try may have acted)"
	}
	return c.Status
}

type stepJSON struct {
	Op        string `json:"op"`
	Title     string `json:"title"`
	Detail    string `json:"detail"`
	Supported bool   `json:"supported"`
}

type detailJSON struct {
	runJSON
	History     bool       `json:"history"`
	Job         bool       `json:"job"`
	BodyUnknown bool       `json:"bodyUnknown"`
	Calls       []callJSON `json:"calls"`
	CallsTotal  int        `json:"callsTotal"`
	CallsFrom   int        `json:"callsFrom"`
	CallsNext   int        `json:"callsNext"`
	Untaken     []string   `json:"untaken"`
	Attempts    []struct {
		N      int    `json:"n"`
		From   string `json:"from"`
		Status string `json:"status"`
	} `json:"attempts"`
	Children []struct {
		Run    string `json:"run"`
		Record string `json:"record"`
	} `json:"children"`
	Advice *struct {
		Summary string     `json:"summary"`
		Steps   []stepJSON `json:"steps"`
	} `json:"advice"`
	Limit *struct {
		Key     string `json:"key"`
		Hidden  int    `json:"hidden"`
		Summary string `json:"summary"`
		Holders []struct {
			Run    string `json:"run"`
			Flow   string `json:"flow"`
			Status string `json:"status"`
			Child  string `json:"child"`
		} `json:"holders"`
	} `json:"limit"`
	CancelWait *struct {
		Summary string `json:"summary"`
	} `json:"cancelWait"`
}

type plannedJSON struct {
	Key       string   `json:"key"`
	Kind      string   `json:"kind"`
	Action    string   `json:"action"`
	NewKey    string   `json:"newKey"`
	DependsOn []string `json:"dependsOn"`
	Status    string   `json:"status"`
	Unknown   bool     `json:"unknown"`
	NoKey     bool     `json:"noKey"`
	EqualTo   []string `json:"equalTo"`
	Signal    string   `json:"signal"`
}

type planJSON struct {
	Run struct {
		Attempt    int `json:"attempt"`
		Generation int `json:"generation"`
	} `json:"run"`
	From        string        `json:"from"`
	Attempt     int           `json:"attempt"`
	Again       []plannedJSON `json:"again"`
	Kept        []string      `json:"kept"`
	Notes       []string      `json:"notes"`
	NotesHidden int           `json:"notesHidden"`
	Unknown     []string      `json:"unknown"`
	Raises      []string      `json:"raises"`
	Effects     []effectJSON  `json:"effects"`
	Hidden      int           `json:"effectsHidden"`
}

type doneJSON struct {
	OK  bool     `json:"ok"`
	Run *runJSON `json:"run"`
}

type bulkJSON struct {
	Matched int    `json:"matched"`
	Changed int    `json:"changed"`
	Failed  int    `json:"failed"`
	DryRun  bool   `json:"dryRun"`
	Next    string `json:"next,omitempty"` // more may match: the after of the next request
}

type pauseJSON struct {
	Queue   string `json:"queue,omitempty"`
	Flow    string `json:"flow,omitempty"`
	Default bool   `json:"default,omitempty"`
}

type queuesJSON struct {
	Queues []struct {
		Name      string    `json:"name"`
		Queued    int       `json:"queued"`
		Delayed   int       `json:"delayed"`
		Running   int       `json:"running"`
		Waiting   int       `json:"waiting"`
		Failed    int       `json:"failed"`
		Changed   int       `json:"changed"`
		OldestDue time.Time `json:"oldestDue"`
		Paused    bool      `json:"paused"`
	} `json:"queues"`
	Scanned   int  `json:"scanned"`
	Truncated bool `json:"truncated"`
}

type scheduleJSON struct {
	Flow     string    `json:"flow"`
	Name     string    `json:"name"`
	Expr     string    `json:"expr"`
	Zone     string    `json:"zone"`
	Misfire  string    `json:"misfire"`
	Revision int       `json:"revision"`
	Next     time.Time `json:"next"`
	Paused   bool      `json:"paused"`
	LastTick time.Time `json:"lastTick"`
	LastRun  string    `json:"lastRun"`
}

type nodeJSON struct {
	Node  string           `json:"node"`
	Flows map[string][]int `json:"flows"`
	Seen  time.Time        `json:"seen"`
}

type versionCountJSON struct {
	Flow      string    `json:"flow"`
	Pin       int       `json:"pin"`
	Runs      int       `json:"runs"`
	Served    bool      `json:"served"`
	OldestDue time.Time `json:"oldestDue"`
}

type flowVersionJSON struct {
	Flow    string     `json:"flow"`
	Mode    string     `json:"mode"`
	Current int        `json:"current"`
	Ramp    int        `json:"ramp"`
	RampPct int        `json:"rampPct"`
	Nodes   []nodeJSON `json:"nodes"`
	Log     []struct {
		At      time.Time `json:"at"`
		By      string    `json:"by"`
		Current int       `json:"current"`
		Ramp    int       `json:"ramp"`
		RampPct int       `json:"rampPct"`
	} `json:"log"`
}

type healthJSON struct {
	OK       bool               `json:"ok"`
	At       time.Time          `json:"at"`
	Stranded []versionCountJSON `json:"stranded"`
}

type featuresJSON struct {
	Abilities []struct {
		Name string `json:"name"`
		Has  bool   `json:"has"`
	} `json:"abilities"`
	Operations []struct {
		Operation string `json:"operation"`
		Supported bool   `json:"supported"`
		Missing   string `json:"missing"`
	} `json:"operations"`
	Payloads bool `json:"payloads"`
}

// rawJSON keeps a value as the user typed it.
type rawJSON = json.RawMessage

// effectJSON is one thing a run did, and what is known of it.
type effectJSON struct {
	Run     string `json:"run"`
	Name    string `json:"name"`
	Attempt int    `json:"attempt"`
	State   string `json:"state"`
	By      string `json:"by"`
}

func (e effectJSON) String() string {
	s := e.Name + ": " + e.State
	if e.By != "" {
		s += " by " + e.By
	}
	return s
}

// forwardJSON is why a run that gave something back does not go back over it.
type forwardJSON struct {
	Why     []string     `json:"why"`
	Effects []effectJSON `json:"effects"`
	Ways    []string     `json:"ways"`
	Hidden  int          `json:"hidden"`
}

// printEffects writes what a run did, one line each.
func printEffects(w io.Writer, es []effectJSON, hidden int) {
	for _, x := range es {
		fprintf(w, "did: %s\n", x)
	}
	if hidden > 0 {
		fprintf(w, "did: %d more, in runs you may not see\n", hidden)
	}
}

// printForward writes a refusal's whole list, one line each.
func printForward(w io.Writer, f *forwardJSON) {
	for _, s := range f.Why {
		fprintf(w, "in the way: %s\n", s)
	}
	printEffects(w, f.Effects, f.Hidden)
	for _, s := range f.Ways {
		fprintf(w, "way on: %s\n", s)
	}
}
