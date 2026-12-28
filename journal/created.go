package journal

// RunCreated is a status only an Observer sees: a start wrote the run. The
// run itself is queued (or waiting for its time) from that write on.
const RunCreated RunStatus = "created"
