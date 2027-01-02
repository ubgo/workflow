// Module tools holds the programs that check this repository: the pages
// (doccheck), the changelog against the last tags (tagdiff), what a module
// makes an app download (depcheck) and files that are compiled programs
// (bincheck). Taskfile.yml runs them. It is a module of its own and never
// released, so what a program here needs never reaches the library.
module github.com/ubgo/workflow/internal/tools

go 1.25.0
