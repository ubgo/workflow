package sqlstore

// The columns that say when a claim takes a run, and who writes each of them. The same
// rules are in Go in package memory (claim.go, limitwait.go), which has no columns:
// it works them out from its maps at each claim. Two tests hold the two together:
// TestDifferential plays the same calls on both, and TestClaimTimeFormsAgree compares
// each SQL form of claim_at with what a save writes. To add a condition, begin at
// claimTimes; its comment says where it goes next.
//
// The save of a run (writeRow) writes every column of {runs} below from its rowMeta, so
// "a save" stands for each write that loads a run. The others are statements over many
// runs, or over one that is not loaded.
//
//	wake_at     when the run's own state makes it due (wakeAt).
//	            A save. Renew: the end of the lease. deleteRun: NULL, on the row that
//	            stays of a kept key.
//	claim_at    when a claim may take it: wake_at, or later or NULL while something holds
//	            it back (claimTimes). It is the claim's index.
//	            A save. Renew (claimWhileRunningSQL), SetPaused (claimAfterPauseSQL),
//	            an offer (claimSQL), an offer taken back (recheckedSQL), a run set aside
//	            beside a refused one (recheckedAtSQL), passOver: a minute on.
//	            deleteRun: NULL.
//	paused      1 while a pause covers the run's flow or queue.
//	            SetPaused, on live runs alone. The save that creates a run, or makes a
//	            stopped one live again, reads the pauses.
//	dead_at     when a claim may end a run that was asked to cancel (deadAt).
//	            A save. Renew. A claim that ends such runs: a later time, so that no
//	            other claim works on them, and heldDown on the runs below.
//	part        a hash of the queue, needs, flow and pin: who can claim one run of a
//	            part can claim all. An offer goes to the first waiters of each part.
//	            A save.
//	blocked     the full key it waits for.
//	            Set by a refused admission, on its own run (admit) and on the due runs
//	            beside it (setAside). Cleared by the claim that takes the run, a move,
//	            the stop of the run, a write that gives back all its slots
//	            (releaseAll) and passOver.
//	recheck_at  when it may ask again though the key is full (Admission.AskAgainAt).
//	timeout_from  what the run's own Timeout counts from, read for recheck_at by the
//	            refusal of a run beside it. A save.
//	outside     the slots of that key that were held outside the engine then.
//	            Both are written and cleared with blocked.
//	woken       the key whose free slot a claimed run was offered.
//	            Set by the claim that takes the run for an offer. Cleared, and the key
//	            offered again, by its admission, by the write that ends the claim, by the
//	            claim after a worker died, by a move, by passOver and by endDead.
//
// Of a limit key ({limits}):
//
//	held        how many slots runs have. An admission adds one, under the row's lock. A
//	            slot given back is taken off by the save, when it offers the free ones
//	            (takeCount), or at once when its own write needs the room.
//	max_runs, no_limit, by_code
//	            the cap. An admission, and a start with SkipWhenFull, write the one their
//	            code declares while by_code is 1. SetLimit writes its own with by_code 0,
//	            and an admission a MaxOf answer with 2.
//	rewake      1 when an offer passed over a waiter that another write held (offer).
//	            Cleared by the claim that offers again (finishWakes).
//	the row     made by the first admission, start or SetLimit that names the key.
//	            Deleted by the prune of the last run that names it (forgetLimits).
//
// A write never sets claim_at of a waiter for a free slot by itself. It notes the key in
// the limitLedger (freed, changed), and the end of the save makes the offers, under the
// key's lock (wakeBlocked). A write that forgets to note a key leaves its waiters asleep
// beside a free slot: that is the mistake to look for first.
