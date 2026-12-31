package journal

// Takes reports whether a body of version v that upgrades from upgradeFrom
// (0: none) may run a run pinned to pin.
func Takes(pin, v, upgradeFrom int) bool {
	return pin == v || (upgradeFrom > 0 && upgradeFrom <= pin && pin < v)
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
