package journal

import "iter"

// Takes reports whether a body of version v that upgrades from upgradeFrom
// (0: none) may run a run pinned to pin.
func Takes(pin, v, upgradeFrom int) bool {
	return pin == v || (upgradeFrom > 0 && upgradeFrom <= pin && pin < v)
}

// BodyFor says which of the bodies of one flow runs a run pinned to pin: the one of that
// version, else the lowest version that takes it (Takes). It is false when none does. A body
// is its version and the version it upgrades from, and no two have one version. A worker and
// a replay both ask here, so a replay runs the code that a worker would.
func BodyFor(pin int, bodies iter.Seq2[int, int]) (version int, ok bool) {
	for v, upgradeFrom := range bodies {
		if v == pin {
			return pin, true
		}
		if Takes(pin, v, upgradeFrom) && (!ok || v < version) {
			version, ok = v, true
		}
	}
	return version, ok
}

// NextPin is the pin of the next ContinueAsNew generation of a run pinned to
// pin: the target version when it is newer and its body declared
// ContinueFrom(continueFrom) covering pin, else pin. A generation never moves
// to an older version.
func NextPin(pin, target, continueFrom int) int {
	if target > pin && continueFrom > 0 && continueFrom <= pin {
		return target
	}
	return pin
}
