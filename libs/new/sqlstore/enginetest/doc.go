// Package enginetest opens sqlstore on real databases for tests: SQLite in
// a file of the test's own, and Postgres (WFTEST_PG_DSN) under a table
// prefix of the test's own, whose tables are dropped after.
//
// # What is where
//
// The tests of the store stand here too, since its own module has no database driver. Each
// file is named after what it checks; "dead" is dead_test.go. One that fits two lines stands
// in the line of what it would find broken.
//
//	The shared suites, on SQL             backendtest engine features journal random_orders random_words
//	                                      workerflows example workerlives
//	Memory and SQL answer alike           diff forwarddiff limitdiff selects farstart
//	Crashes, and machines that stop       kill groupkill lostlink stopped takeover leftdeadline
//	                                      clockback skew hostclock
//	Claims                                claim claimtime slowclaim lateclaim holds lacked backlog
//	                                      childpriority
//	Leases, renewals and late writes      renew gate leaserace latewrite takeback operator lostnode
//	                                      noderows
//	Dead workers and cancelled runs       dead deadtree cancel cancelfilter cancelledread manychildren
//	Limits of runs, and who gets a slot   limitorder limitwake largecap firstkey swapkeys fiftyworkers live scale
//	                                      limitmodel limitcrowd twoplaces
//	Buckets of package ratelimit          buckets observe
//	Children and groups                   fanout groups groupparts spawnlease startagain replaced
//	                                      endedkids keptstart
//	Resets and giving back                forwardrace refundrace forwardfault seenrace undomark
//	Prune                                 prune prunekeys prunerace prunesteps pruned_child oldgens
//	                                      prunemarked
//	Pauses, and writes of many runs       pause pausemark unpause liveparent cancelpages moveparts
//	Schedules and versions                schedulerelease versions checksends
//	Order of locks                        childlock lockdepth lockorder onewalk apptxlocks samekey
//	                                      busytop
//	The app's transactions, and notices   apptx appwrites notify resultnotice commitbusy
//	Damaged rows                          anynumber damagedcount damagedparent damagedrows damagedstart
//	                                      textnumbers schedmend
//	Long texts and big writes             bigwrite longtexts toobig
//	What a statement reads, and its plan  plans planscale serialplans query statuslist endedthings
//	                                      measure storereads
//	Options of the store                  storeoptions nearprefix poolear
//	Helpers, and their own tests          engines filelist faults helpers locks provider proxy rig runs
//	                                      workers
//
// The suites that other backends run too are in engine/backendtest and journal/journaltest,
// and the tests that need no database are beside the code in sqlstore. part.sh runs a share
// of all these tests.
package enginetest
