package backendtest_test

var limitEngineFaults = []fault{
	{"a parked run never gives its slot back", []string{"limits/a-parent-that-gives-way-blocks-no-child", "limits/parked-holder-keeps-its-slot", "limits/backoff-frees-the-slot"}, parks(false)},
}
