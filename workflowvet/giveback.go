package workflowvet

import "go/ast"

// cutRefunds finds a Timeout on the Define of a flow that gives work back. At that time the run is
// cancelled where it stands, also between two tries of a refund, and no reset is taken then.
func (u *unit) cutRefunds() {
	for _, d := range u.flows {
		if d.timeout == nil || d.body == nil {
			continue
		}
		found := false
		for _, n := range u.reach(d.body) {
			eachCall(n, func(c *ast.CallExpr) bool {
				found = found || u.callee(c) == "Compensating"
				return !found
			})
		}
		if found {
			u.advise(d.timeout.Pos(), "flow "+d.name+" gives work back and has a Timeout: when the time is over the run is cancelled, also in the middle of a refund, "+
				"and takes no reset: put a Timeout on each Wait and an Until into each Retry instead")
		}
	}
}
