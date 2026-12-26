// Module legacy is the v0.2 library, moved aside while v0.3 is built. It is
// never released: v0.2 stays at its tags and on main. It keeps the module
// path its own packages import, so nothing in it was rewritten, and it is
// built only through legacy/go.work, never from the repository root.
module github.com/ubgo/workflow

go 1.24.0
