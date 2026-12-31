// Package versions says which version of a flow new runs get when the caller
// names none (a Ref start, a schedule tick): Read shows the setting and its
// log, SetCurrent, Ramp and FollowFleet change it. A change that would pin new
// runs to a version nobody serves is refused unless it is forced.
//
// A run that exists keeps its version: Engine.Move moves it, and
// Engine.Versions counts the runs of each.
//
// To take a release back without holding up its runs, keep both bodies in the worker and
// call SetCurrent with the old version. When the old program is put back instead, new runs
// get the old version by themselves, unless SetCurrent or Ramp set another, and the runs
// of the new one wait until a worker serves it again.
package versions
