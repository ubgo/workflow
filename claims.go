package workflow

import "context"

// ClaimHolder stops one client taking new work while what it runs goes on,
// and lets it take work again. A client implements it when it declares
// CapHoldClaims.
//
// It is for replacing the workers of an application without cutting a long
// step: start the new workers, hold the claims of the old ones, and stop an
// old one when it runs nothing, however long that takes. Pauser cannot do
// that, because a pause is stored and stops every client of the store;
// Drainer cannot either, because it ends the client and cannot be undone.
//
// HoldClaims stops this client claiming step attempts, in every queue.
// When it returns nil no later attempt is claimed until ResumeClaims; a
// claim that was being made when it was called has either landed, and then
// that attempt runs like any other, or found nothing. Attempts already
// claimed go on: their leases are renewed, and their checkpoints, results
// and completions are written as usual. Everything else the client does is
// unchanged: it enqueues, answers queries, fires schedules and moves
// waiting work forward for the clients that claim. It returns ctx's error
// when ctx ended before the claim in progress did; claims are held then
// too.
//
// ResumeClaims lets the client claim again, at once.
//
// ClaimsHeld reports whether claims are held. All three may be called at
// any time, before Start and after the client stopped included, from any
// goroutine; holding twice or resuming twice is the same as once. The hold
// belongs to the client's value and is not stored: a new client starts
// claiming unless it was built to start held (the drivers' WithClaimsHeld).
//
//ds:def id=claimholder-h8tq3w5n owner=@khanakia stability=stable
type ClaimHolder interface {
	HoldClaims(ctx context.Context) error
	ResumeClaims(ctx context.Context) error
	ClaimsHeld() bool
}
