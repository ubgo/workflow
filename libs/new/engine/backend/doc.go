// Package backend is the contract between the engine and storage: what a
// new storage technology implements to keep runs and hand them out.
//
// Backend is the part each one has. Everything else it may do is an optional
// ability: a small interface of its own with a name (Capability), and Has says
// whether a backend has it. The rows and requests the engine and a backend
// hand each other are here too, and what both of them ask about abilities
// (Has, As, Implements, Features, Unsupported), and the rules every backend applies
// alike inside its own write (FleetVersion, Needs). A backend imports this
// package and not the engine. The suite in engine/backendtest says what each
// method must do, and proves that a backend does it.
package backend
