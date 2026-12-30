package backendtest

// Within is within, for the faults.
var Within = within

// CaseNames are the names of the suite's cases, for the fault table.
func CaseNames() []string {
	out := make([]string, len(cases))
	for i, c := range cases {
		out[i] = c.name
	}
	return out
}
