package backendtest

// Within is within, for the faults.
var Within = within

// InvariantRounds is invariants, for the test of its rounds.
var InvariantRounds = invariants

// CaseNames are the names of the suite's cases, for the fault table.
func CaseNames() []string {
	out := make([]string, len(cases))
	for i, c := range cases {
		out[i] = c.name
	}
	return out
}
