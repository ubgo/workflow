package sqltest

import "testing"

// promise is one thing the store promises its caller, as the comment of
// package sqlrecorder has it.
type promise string

const (
	endsWithItsCtx        promise = "a call returns within 3 seconds of the end of its ctx"
	writesEndInTime       promise = "a write, and each transaction of a prune, ends within the write timeout and 3 seconds, whatever holds it up"
	leavesNothingBehind   promise = "once a call returned, no session of the store waits for a lock, or holds one while it does nothing, for more than 3 seconds"
	archivedIsDeleted     promise = "a batch the archive took is deleted though the prune's ctx ended, for at most one write timeout"
	silenceEnds           promise = "on a dead network the database lets go of a transaction 10 seconds after it last heard from the client"
	connectionAsItWas     promise = "a connection goes back to the pool with the app's own settings and no transaction, or is closed"
	deletesOnlyWhatItRead promise = "a prune deletes only what it read under the run's lock, and nothing that was to be archived and was not"
	migrateBesideOthers   promise = "any number of replicas may call Migrate as they start, beside writers"
)

// provedBy names the tests of each promise beside the ways of the matrix.
var provedBy = map[promise][]func(*testing.T){
	endsWithItsCtx: {
		TestArchivedBatchHasOneWriteTimeoutAfterTheEnd,
		TestNothingBeginsAfterTheEnd,
	},
	writesEndInTime: {
		TestPutCallsHasOneWriteTimeout,
		TestTrimOfABigRun,
		TestARunOfManyCallsIsArchived,
		TestACallAsBigAsAPacketIsArchived,
		TestPruneIsOneTransactionPerRun,
		TestLostConnections,
		TestWritesLeaveOtherRunsAlone,
		TestPruneOfASmallTableLeavesOthersAlone,
		TestPruneEndsWithTheDatabase,
	},
	leavesNothingBehind: {
		TestDoubtfulConnectionIsClosed,
	},
	archivedIsDeleted: {
		TestArchivedBatchIsDeletedAfterTheEnd,
		TestArchivedBatchHasOneWriteTimeoutAfterTheEnd,
		TestPruneIsOneTransactionPerRun,
	},
	silenceEnds: {
		TestSilentLineAtTheDefaultTimeout,
	},
	connectionAsItWas: {
		TestAnyDatabaseCharacterSet,
		TestSessionIsGivenBackAsItWas,
		TestCutAtEachStatement,
		TestReadsAreFresh,
		TestDoubtfulConnectionIsClosed,
	},
	deletesOnlyWhatItRead: {
		TestLateRowKeepsTheArchivedCopy,
		TestArchiveFunctionSeesEveryCall,
		TestPruneKeepsACallItDidNotRead,
		TestALateCallIsTrimmedToo,
		TestPruneDeletesOnlyWhatItRead,
		TestEveryCallIsAccountedFor,
		TestTrimOfABigRun,
		TestArchiveTakesCallsCommittedMeanwhile,
		TestPruneChecksDueUnderTheLock,
		TestOrphanPruneChecksAgeUnderTheLock,
		TestOrphanPruneSeesTheRunLand,
		TestFirstRunWriteWaitsForItsCalls,
		TestCallWriteWaitsForItsRun,
		TestPruneGoesOnAfterALostAnswer,
		TestUnfitRunIsKept,
		TestAKilledPruneLeavesTheRunOnOneSide,
		TestAWriteVoidsTheCopiedParts,
		TestTwoPrunesMoveARunOnce,
		TestARunThatCameBackIsMerged,
		TestABigRunGoesToBothArchives,
		TestAnEarlierArchiveRowIsRead,
		TestPruneNamesTen,
	},
	migrateBesideOthers: {
		TestMigrateUpgradesOldTables,
		TestMigrateTogether,
		TestMigrateReleasesItsLock,
		TestMigrateLeavesARunningPruneAlone,
		TestMigrateUpgradesBesideAWrite,
		TestMigrateStartsAgainAfterADeadlock,
		TestMigrateIntoTheFirstSchema,
		TestMigrateBesideAPruneAndAWrite,
		TestWritesOpenEveryTableFirst,
		TestFailedMigrateLeavesNoLock,
	},
}

// Every way of the matrix proves a promise, and each promise is proven by a
// way or by a test of its own.
func TestEveryPromiseIsTested(t *testing.T) {
	by := map[promise]int{}
	for _, w := range ways {
		if len(w.proves) == 0 {
			t.Errorf("%q proves nothing", w.name)
		}
		for _, p := range w.proves {
			by[p]++
		}
	}
	for p, tests := range provedBy {
		by[p] += len(tests)
	}
	for _, p := range []promise{endsWithItsCtx, writesEndInTime, leavesNothingBehind, archivedIsDeleted, silenceEnds, connectionAsItWas,
		deletesOnlyWhatItRead, migrateBesideOthers} {
		if t.Logf("%d: %s", by[p], p); by[p] == 0 {
			t.Errorf("nothing tests that %s", p)
		}
	}
}
