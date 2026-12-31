package cli

import (
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

// table writes aligned columns: a header row (none for a key/value
// list), then rows.
type table struct{ tw *tabwriter.Writer }

func newTable(w io.Writer, header ...string) *table {
	t := &table{tw: tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)}
	if len(header) > 0 {
		t.row(header...)
	}
	return t
}

// row writes one row. Each cell goes through escapeText, so a tab, newline
// or terminal escape inside a cell is shown escaped and cannot break the
// columns or reach the terminal; the tabs between cells are ours.
func (t *table) row(cells ...string) {
	for i, c := range cells {
		cells[i] = escapeText(c)
	}
	writeRaw(t.tw, strings.Join(cells, "\t"))
}

func (t *table) flush() error { return t.tw.Flush() }

// sortedKeys is m's keys in order, for stable label output.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// formatTime prints a time, or "-" for none.
func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// orDash is s, or "-" when empty.
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
