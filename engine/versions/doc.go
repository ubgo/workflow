// Package versions says which version of a flow new runs get when the caller
// names none (a Ref start, a schedule tick): Read shows the setting and its
// log, SetCurrent, Ramp and FollowFleet change it. A change that would pin new
// runs to a version nobody serves is refused unless it is forced.
//
// A run that exists keeps its version: Engine.Move moves it, and
// Engine.Versions counts the runs of each.
package versions
