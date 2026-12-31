package backend

// UpTo is the rule for the n of a method that reads or changes up to n things:
// Live, Done, MoveMatching, Prune, FireDue, Holders and Waiters. It returns n,
// and 0 for an n below 0: a caller that counted down too far gets nothing, never
// everything. The Limit of a RunQuery has another rule, where 0 means all.
func UpTo(n int) int { return max(n, 0) }
