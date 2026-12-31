package hostkit

import (
	"fmt"

	"github.com/ubgo/workflow/journal"
)

// HistoryFile is the name of the file of a saved history, "order.v2.<name>.json": the
// one that workflowtest and engine/history write under, so a folder that both fill has
// one kind of names. name tells the runs of a flow and version apart, such as the
// instance id.
func HistoryFile(h journal.View, name string) string {
	return fmt.Sprintf("%s.v%d.%s.json", h.Flow, h.Pin, name)
}
