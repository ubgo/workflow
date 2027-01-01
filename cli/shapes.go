package cli

import (
	"time"
)

// The JSON shapes the admin API answers with, as far as the CLI reads
// them. --json prints the raw answer, so a field missing here is still
// visible there.

type errorJSON struct {
	Message string `json:"message"`
	Code    string `json:"code"`
	Since   string `json:"since"` // what the text does not know, from the server
}

// text is the error for a person, "-" for none.
func (e *errorJSON) text() string {
	switch {
	case e == nil:
		return "-"
	case e.Since == "":
		return e.Message
	}
	return e.Message + " (" + e.Since + ")"
}

type runJSON struct {
	ID         string            `json:"id"`
	Flow       string            `json:"flow"`
	Key        string            `json:"key"`
	Status     string            `json:"status"`
	Pin        int               `json:"pin"`
	Attempt    int               `json:"attempt"`
	Queue      string            `json:"queue"`
	Labels     map[string]string `json:"labels"`
	DueAt      time.Time         `json:"dueAt"`
	WaitingFor string            `json:"waitingFor"`
	Parent     string            `json:"parent"`
	ChangedBy  string            `json:"changedBy"`
	Error      *errorJSON        `json:"error"`
	Created    time.Time         `json:"created"`
	Ended      time.Time         `json:"ended"`
}

type pageJSON struct {
	Runs    []runJSON `json:"runs"`
	Next    string    `json:"next"`
	Damaged int       `json:"damaged"` // runs of the page that cannot be read
}

type callJSON struct {
	Key     string     `json:"key"`
	Kind    string     `json:"kind"`
	Status  string     `json:"status"`
	Unknown bool       `json:"unknown"`
	Unsure  bool       `json:"unsure"`
	Tries   int        `json:"tries"`
	Error   *errorJSON `json:"error"`
	Ended   time.Time  `json:"ended"`
	// Compensates is the key of the call that this one gives back.
	Compensates string `json:"compensates"`
}

// kind is the call's kind, and what it gives back.
func (c callJSON) kind() string {
	if c.Compensates == "" {
		return c.Kind
	}
	return c.Kind + ", to give back " + c.Compensates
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
	Title     string `json:"title"`
	Detail    string `json:"detail"`
	Supported bool   `json:"supported"`
}

type detailJSON struct {
	runJSON
	Waits []struct {
		Key      string `json:"key"`
		Signal   string `json:"signal"`
		AnswerID string `json:"answerId"`
	} `json:"waits"`
	History     bool       `json:"history"`
	BodyUnknown bool       `json:"bodyUnknown"`
	UndoBegan   bool       `json:"undoBegan"`
	Calls       []callJSON `json:"calls"`
	CallsTotal  int        `json:"callsTotal"`
	CallsFrom   int        `json:"callsFrom"`
	CallsNext   int        `json:"callsNext"`
	// PastTotal counts the older attempts and generations, ChildrenTotal the children.
	PastTotal     int `json:"pastTotal"`
	ChildrenTotal int `json:"childrenTotal"`
	Advice        *struct {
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

type plannedCallJSON struct {
	Key       string   `json:"key"`
	Kind      string   `json:"kind"`
	NewKey    string   `json:"newKey"`
	RaisesKey bool     `json:"raisesKey"`
	DependsOn []string `json:"dependsOn"`
	Status    string   `json:"status"`
	Unknown   bool     `json:"unknown"`
	NoKey     bool     `json:"noKey"`
	EqualTo   []string `json:"equalTo"`
	Signal    string   `json:"signal"`
}

type resetPointsJSON struct {
	Points []struct {
		From     string `json:"from"`
		KeepDone bool   `json:"keepDone"`
		IsGuess  bool   `json:"isGuess"`
		Why      string `json:"why"`
	} `json:"points"`
}

type resetPlanJSON struct {
	Mark        string            `json:"mark"`
	From        string            `json:"from"`
	Attempt     int               `json:"attempt"`
	Again       []plannedCallJSON `json:"again"`
	Kept        []string          `json:"kept"`
	Notes       []string          `json:"notes"`
	NotesHidden int               `json:"notesHidden"`
	Running     int               `json:"stillRunning"`
	Unknown     []string          `json:"unknown"`
	Raises      []string          `json:"raises"`
	Effects     []effectJSON      `json:"effects"`
	Hidden      int               `json:"effectsHidden"`
}

type changeJSON struct {
	Run *runJSON `json:"run"`
}

type bulkJSON struct {
	Matched int    `json:"matched"`
	Changed int    `json:"changed"`
	Failed  int    `json:"failed"`
	DryRun  bool   `json:"dryRun"`
	Damaged int    `json:"damaged,omitempty"` // runs that cannot be read
	Next    string `json:"next,omitempty"`    // more may match: the after of the next request
}

type pauseJSON struct {
	Queue   string `json:"queue,omitempty"`
	Flow    string `json:"flow,omitempty"`
	Default bool   `json:"default,omitempty"`
}

type pausesJSON struct {
	Paused []pauseJSON `json:"paused"`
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
	Damaged   int  `json:"damaged"` // live runs that cannot be read
}

type scheduleJSON struct {
	Flow    string    `json:"flow"`
	Name    string    `json:"name"`
	Expr    string    `json:"expr"`
	Zone    string    `json:"zone"`
	Next    time.Time `json:"next"`
	Paused  bool      `json:"paused"`
	LastRun string    `json:"lastRun"`
}

type schedulesJSON struct {
	Schedules []scheduleJSON `json:"schedules"`
	Damaged   []string       `json:"damaged"`
}

type nodeJSON struct {
	Node  string           `json:"node"`
	Flows map[string][]int `json:"flows"`
	Seen  time.Time        `json:"seen"`
}

type nodesJSON struct {
	Nodes []nodeJSON `json:"nodes"`
}

type versionCountJSON struct {
	Flow      string    `json:"flow"`
	Pin       int       `json:"pin"`
	Runs      int       `json:"runs"`
	Served    bool      `json:"served"`
	OldestDue time.Time `json:"oldestDue"`
}

type versionsJSON struct {
	Versions []versionCountJSON `json:"versions"`
}

type flowVersionJSON struct {
	Flow    string `json:"flow"`
	Mode    string `json:"mode"`
	Current int    `json:"current"`
	Ramp    int    `json:"ramp"`
	RampPct int    `json:"rampPct"`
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
	Operations []struct {
		Operation string `json:"operation"`
		Supported bool   `json:"supported"`
		Missing   string `json:"missing"`
	} `json:"operations"`
	Payloads bool `json:"payloads"`
}

// effectJSON is one thing a run did, and what is known of it.
type effectJSON struct {
	Name  string `json:"name"`
	State string `json:"state"`
	By    string `json:"by"`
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
