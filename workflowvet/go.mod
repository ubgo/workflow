// Module workflowvet checks flow code before it runs. It is apart from the
// library because it needs golang.org/x/tools, which no app that only runs
// flows should download.
module github.com/ubgo/workflow/workflowvet

go 1.24.0

require golang.org/x/tools v0.39.0

require (
	golang.org/x/mod v0.30.0 // indirect
	golang.org/x/sync v0.18.0 // indirect
)
