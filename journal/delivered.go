package journal

import "slices"

// A run remembers the id of each delivery, so that the same one is not kept a
// second time. The ids of the current generation are in RunState.Delivered. When
// the generation ends, an id goes where its signal goes: along to the next one
// while no wait has taken it, else to the history with the generation
// (PastState.Delivered). There it stays until PruneOld prunes the generation.

// hasDelivery reports whether the run remembers a delivery.
func (st *RunState) hasDelivery(id string) bool {
	return st.Delivered[id] || slices.ContainsFunc(st.Past, func(p *PastState) bool { return slices.Contains(p.Delivered, id) })
}

// remember notes a delivery to the current generation. "" is no id.
func (st *RunState) remember(id string) {
	if id == "" {
		return
	}
	if st.Delivered == nil {
		st.Delivered = map[string]bool{}
	}
	st.Delivered[id] = true
}

// leaveDeliveries moves the ids of the generation that ended to its stretch, but
// not those of the signals the run still keeps.
func (st *RunState) leaveDeliveries(p *PastState) {
	kept := map[string]bool{}
	for _, s := range st.Signals {
		kept[s.Record.DeliveryID] = true
	}
	for id := range st.Delivered {
		if !kept[id] {
			p.Delivered = append(p.Delivered, id)
			delete(st.Delivered, id)
		}
	}
	slices.Sort(p.Delivered)
}

// takeDelivery moves the id of a signal that is offered again from the stretch
// back to the current generation.
func (st *RunState) takeDelivery(p *PastState, id string) {
	if i := slices.Index(p.Delivered, id); i >= 0 {
		p.Delivered = slices.Delete(p.Delivered, i, i+1)
		st.remember(id)
	}
}
