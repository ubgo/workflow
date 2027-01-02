package journal

// LiveTx is an optional ability of a Tx: it tells with one question which of many
// runs have not ended. The Store asks it before it cancels the children of a run,
// so a run that had 100,000 children, all ended, does not read each of them to end
// itself. Without it every child is read with Run.
type LiveTx interface {
	// Live returns those of ids that have not ended, in any order, as they are after
	// the changes this Update made so far. A run that is not there is left out. An id
	// too many does no harm, since the Store looks at each before it changes it; one
	// that is missing is a child that nobody cancels.
	//
	// Live needs no lock on the runs. The write that asks has locked the run that
	// started them, and an ended run lives again only through a write that reads that
	// run with its lock: a call that starts it again, or a reset of the run alone.
	Live(ids []RunID) ([]RunID, error)
}

// liveOf are the links whose runs may still have to be cancelled, in the order of
// links: all of them when the Tx is no LiveTx.
func liveOf(tx Tx, links []ChildLink) ([]ChildLink, error) {
	lt, ok := tableTx(tx).(LiveTx)
	if !ok || len(links) == 0 {
		return links, nil
	}
	ids := make([]RunID, len(links))
	for i, l := range links {
		ids[i] = l.Run
	}
	live, err := lt.Live(ids)
	if err != nil {
		return nil, err
	}
	is := make(map[RunID]bool, len(live))
	for _, id := range live {
		is[id] = true
	}
	var out []ChildLink
	for _, l := range links {
		if is[l.Run] {
			out = append(out, l)
		}
	}
	return out, nil
}
