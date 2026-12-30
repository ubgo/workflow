package memory

// RunAllPatience is how long RunAll looks on without movement before it
// reports a stall, for tests whose step must outlast it.
const RunAllPatience = runAllStall * runAllPoll
