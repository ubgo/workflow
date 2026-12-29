package backendtest

// CaseNames are the names of the suite's cases, for the fault table.
func CaseNames() []string {
	out := make([]string, len(cases))
	for i, c := range cases {
		out[i] = c.name
	}
	return out
}
