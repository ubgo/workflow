package cli

import (
	"flag"
	"net/url"
	"strconv"
	"strings"
)

// --- filters ---

// repeatedFlag collects a repeated flag.
type repeatedFlag []string

func (m *repeatedFlag) String() string     { return strings.Join(*m, ",") }
func (m *repeatedFlag) Set(v string) error { *m = append(*m, v); return nil }

// filter is the run filter flags shared by list and bulk commands.
type filter struct {
	flow             string
	statuses, labels repeatedFlag
	limit            int
}

func (f *filter) register(fs *flag.FlagSet, withStatus bool) {
	fs.StringVar(&f.flow, "flow", "", "only runs of this flow")
	if withStatus {
		fs.Var(&f.statuses, "status", "only runs in these statuses, comma-separated or repeated")
	}
	fs.Var(&f.labels, "label", "only runs with label key=value, repeatable")
	fs.IntVar(&f.limit, "limit", 0, "at most this many runs (0: a list's page, or all runs with --all)")
}

func (f *filter) set() bool { return f.flow != "" || len(f.statuses) > 0 || len(f.labels) > 0 }

// statusList is the --status values, each split on commas.
func (f *filter) statusList() []string {
	var out []string
	for _, raw := range f.statuses {
		for _, s := range strings.Split(raw, ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

// check validates what the CLI can check before asking; status names are
// the server's to refuse.
func (f *filter) check() error {
	for _, l := range f.labels {
		if k, _, ok := strings.Cut(l, "="); !ok || k == "" {
			return usagef("--label %q: want key=value", l)
		}
	}
	if f.limit < 0 {
		return usagef("--limit is a count")
	}
	return nil
}

// query is the filter as GET query parameters.
func (f *filter) query() url.Values {
	v := url.Values{}
	if f.flow != "" {
		v.Set("flow", f.flow)
	}
	if st := f.statusList(); len(st) > 0 {
		v.Set("status", strings.Join(st, ","))
	}
	for _, l := range f.labels {
		v.Add("label", l)
	}
	if f.limit > 0 {
		v.Set("limit", strconv.Itoa(f.limit))
	}
	return v
}

// bulkBody is the filter in a bulk POST body.
type bulkBody struct {
	Flow     string            `json:"flow,omitempty"`
	Statuses []string          `json:"statuses,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
	Limit    int               `json:"limit,omitempty"`
	After    string            `json:"after,omitempty"`
	DryRun   bool              `json:"dryRun,omitempty"`
}

func (f *filter) body(dry bool) bulkBody {
	b := bulkBody{Flow: f.flow, Statuses: f.statusList(), Limit: f.limit, DryRun: dry}
	for _, l := range f.labels {
		k, v, _ := strings.Cut(l, "=")
		if b.Labels == nil {
			b.Labels = map[string]string{}
		}
		b.Labels[k] = v
	}
	return b
}
