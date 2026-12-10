package sqlstore

import (
	"strings"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/workflow"
)

// The numbered migrations every release before auto mode applied, kept as
// history only. Nothing runs them any more: a database they made is
// adopted from its old ledger, <prefix>migrations (contribute.go,
// LegacyLedgers), where each recorded row is checked once against the
// script below and copied into the auto-mode ledger as a baseline row. The
// tables themselves are declared in tables.go.
//
// Every function here renders exactly the text the release that shipped it
// ran, so its checksum is the one the old ledger holds. Never edit any of
// it: an edited script makes every database that ran it fail adoption with
// migrate.ErrChecksumMismatch. TestLegacy_ChecksumsAreFrozen pins them.

// aggregateMigrations is every AggregateStore schema change, in order,
// under the same rules as migrations: never edit a released one, append a
// new one.
func (s *AggregateStore) aggregateMigrations() []migrate.Migration {
	stmts := s.st.render(aggregateDefs(typesFor(s.st.engine)))
	for i, q := range stmts {
		stmts[i] = s.st.legacyNames.Replace(q)
	}
	return []migrate.Migration{
		{Owner: s.st.owner(AggregateMigrationOwner), Name: "001_aggregate", Script: s.st.script(stmts)},
	}
}

// aggregateDefs is AggregateStore's tables. Their rendered text is frozen
// once released, like ddl.
func aggregateDefs(t sqlTypes) []tableDef {
	return []tableDef{
		{stem: tblAggGroups, lines: []string{
			// group_hash is the SHA-256 of the group in hex, as in
			// unique_locks: a fixed-width primary key whatever the group's
			// length. The primary key is what makes two first Appends of
			// one group race to one row (ADR-0003, a structural
			// constraint).
			"group_hash " + t.id + " NOT NULL PRIMARY KEY",
			// gkey is the group as given, for an operator reading the
			// table.
			"gkey " + t.text + " NOT NULL",
			// ver is bumped first by every Append and Take, which is how
			// they lock the group before reading its items.
			"ver " + t.int + " NOT NULL",
		}},
		{stem: tblAggItems, lines: []string{
			// id orders a group's items: rows are inserted under the
			// group's lock, so a later item always has a larger id.
			"id " + t.serial,
			"group_hash " + t.id + " NOT NULL",
			// item is the payload as Append got it.
			"item " + t.blob + " NOT NULL",
			// at_ns is Append's now in Unix nanoseconds; the oldest
			// pending one is the group's first.
			"at_ns " + t.int + " NOT NULL",
		}, indexes: []index{{"group_id", "group_hash, id"}}},
	}
}

// archiveDefs is the cold tables of migration 007.
func archiveDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunsArchive, lines: []string{
		// One row per run, moved once from runs.
		"id " + t.id + " NOT NULL PRIMARY KEY",
		"scheduled_id " + t.id,
		"workflow " + t.name + " NOT NULL",
		// status is the run's terminal state as runs stored it.
		"status " + t.short + " NOT NULL",
		"labels " + t.text + " NOT NULL",
		"payload " + t.blob,
		"err " + t.text,
		"created_at " + t.int + " NOT NULL",
		"finished_at " + t.int + " NOT NULL",
		// archived_at is when Prune moved it, on the scheduling clock.
		"archived_at " + t.int + " NOT NULL",
	}, indexes: []index{{"wf", "workflow, finished_at"}}}, {stem: tblStepsArchive, lines: []string{
		// The output of each step of an archived run that succeeded.
		"run_id " + t.id + " NOT NULL",
		"name " + t.name + " NOT NULL",
		"out_data " + t.blob,
		"PRIMARY KEY (run_id, name)",
	}}}
}

// bucketMigrations is every BucketStore schema change, in order, under the
// same rules as migrations: never edit a released one, append a new one.
func (s *store) bucketMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(BucketMigrationOwner), Name: "001_buckets", Script: s.script(s.render(bucketDefs(typesFor(s.engine))))},
	}
}

// bucketDefs is BucketStore's table. Its rendered text is frozen once
// released, like ddl.
func bucketDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblBuckets, lines: []string{
		// key_hash is the SHA-256 of the key in hex, as in unique_locks. The
		// primary key is what makes two first Takes of one key race to one
		// row (ADR-0003, a structural constraint).
		"key_hash " + t.id + " NOT NULL PRIMARY KEY",
		// bkey is the key as given, for an operator reading the table.
		"bkey " + t.text + " NOT NULL",
		// level is the bucket's level at at_ns, in shortest-round-trip
		// decimal text: no engine's float type reads back the exact value
		// MemoryBuckets holds, and the level is only ever read inside the
		// locked transaction.
		"level " + t.name + " NOT NULL",
		// at_ns is when level was set, in Unix nanoseconds of the caller's
		// now.
		"at_ns " + t.int + " NOT NULL",
		// ver is bumped first by every Take and Observe, which is how they
		// lock the row before reading it.
		"ver " + t.int + " NOT NULL",
	}}}
}

// gapDefs is migration 014: side tables, never a new column on runs or
// schedules, for the reason scheduleTenantDefs gives (an ALTER TABLE ADD
// COLUMN cannot be written to run twice on MySQL).
func gapDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblCheckpoints, lines: []string{
		"run_id " + t.id + " NOT NULL",
		"step " + t.name + " NOT NULL",
		"data " + t.blob,
		// saved_at and expires_at are Unix nanoseconds on the scheduling
		// clock; expires_at 0: kept until the run ends.
		"saved_at " + t.int + " NOT NULL",
		"expires_at " + t.int + " NOT NULL",
		// One checkpoint per step of a run: a save replaces it.
		"PRIMARY KEY (run_id, step)",
	}}, {stem: tblRunNext, lines: []string{
		"workflow " + t.name + " NOT NULL",
		"ikey " + t.name + " NOT NULL",
		// run_id is the pending run: scheduled, run_at parkedRunAt, no
		// idem_active until its holder ends (promoteNext).
		"run_id " + t.id + " NOT NULL",
		// run_at is the pending run's own Job.RunAt (0: none), the
		// earliest it may start once promoted.
		"run_at " + t.int + " NOT NULL",
		// At most one run waits behind a key: the guard that makes a
		// concurrent enqueue fold into the one already stored.
		"PRIMARY KEY (workflow, ikey)",
	}, indexes: []index{{"run", "run_id"}}}, {stem: tblScheduleKey, lines: []string{
		"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
		// template is Schedule.IdempotencyKey; never empty here.
		"template " + t.text + " NOT NULL",
		// on_held is Schedule.OnHeld ("" for the default).
		"on_held " + t.short + " NOT NULL",
	}}}
}

// limitDefs are migration 012's table.
func limitDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunLimits, lines: []string{
		"run_id " + t.id + " NOT NULL",
		"workflow " + t.name + " NOT NULL",
		"lim " + t.int + " NOT NULL",
		"lkey " + t.name + " NOT NULL",
		// One key per limit of a run: a re-admission replaces its rows.
		"PRIMARY KEY (run_id, lim)",
	}, indexes: []index{{"bucket", "workflow, lim, lkey"}}}}
}

// dataMigrations is every DataStore schema change, in order, under the
// same rules as migrations: never edit a released one, append a new one.
func (s *store) dataMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(DataMigrationOwner), Name: "001_data", Script: s.script(s.render(dataDefs(typesFor(s.engine))))},
	}
}

// dataDefs is DataStore's table. Its rendered text is frozen once
// released, like ddl.
func dataDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblData, lines: []string{
		// key_hash is the SHA-256 in hex of workflow.DataScope.Key(name),
		// which is as long as the scope name and the value name together,
		// past any indexable width. One row per key: the primary key is
		// what makes two first Puts of one key race to one row (ADR-0003,
		// a structural constraint).
		"key_hash " + t.id + " PRIMARY KEY",
		// kind, scope and name are the key's parts, kept readable for an
		// operator; lookups go by key_hash only.
		"kind " + t.short + " NOT NULL",
		"scope " + t.text + " NOT NULL",
		"name " + t.text + " NOT NULL",
		"val " + t.blob + " NOT NULL",
		// ver is the workflow.DataVersion: 1 on insert, one more on every
		// write.
		"ver " + t.int + " NOT NULL",
	}}}
}

// debounceMigrations is every DebounceStore schema change, in order, under
// the same rules as migrations: never edit a released one, append a new one.
func (s *store) debounceMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(DebounceMigrationOwner), Name: "001_debounce", Script: s.script(s.render(debounceDefs(typesFor(s.engine))))},
	}
}

// debounceDefs is DebounceStore's table. Its rendered text is frozen once
// released, like ddl.
func debounceDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblDebounce, lines: []string{
		// key_hash is the SHA-256 of the key in hex, as in unique_locks: a
		// fixed-width primary key whatever the key's length. The primary key
		// is what makes two first Swaps of one key race to one row
		// (ADR-0003, a structural constraint).
		"key_hash " + t.id + " NOT NULL PRIMARY KEY",
		// dkey is the key as given, for an operator reading the table.
		"dkey " + t.text + " NOT NULL",
		// first_at and run_at are DebounceBurst.First and RunAt in Unix
		// nanoseconds.
		"first_at " + t.int + " NOT NULL",
		"run_at " + t.int + " NOT NULL",
		// run_id and scheduled_id are DebounceBurst.Ref; empty when unset.
		"run_id " + t.name + " NOT NULL",
		"scheduled_id " + t.name + " NOT NULL",
		// ver is bumped first by every Swap, which is how Swap locks the
		// row before reading it.
		"ver " + t.int + " NOT NULL",
	}, indexes: []index{{"run_at", "run_at"}}}}
}

// disableMigrations is every DisableStore schema change, in order, under
// the same rules as migrations: never edit a released one, append a new
// one.
func (s *DisableStore) disableMigrations() []migrate.Migration {
	stmts := s.st.render(disableDefs(typesFor(s.st.engine)))
	for i, q := range stmts {
		stmts[i] = s.st.legacyNames.Replace(q)
	}
	return []migrate.Migration{
		{Owner: s.st.owner(DisableMigrationOwner), Name: "001_disable", Script: s.st.script(stmts)},
	}
}

// disableDefs is DisableStore's table. Its rendered text is frozen once
// released, like ddl.
func disableDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblDisabled, lines: []string{
		// key_hash is the SHA-256 of the key in hex, as in unique_locks: a
		// fixed-width primary key whatever the key's length (an endpoint
		// URL can be long). The primary key is what makes two first Fails
		// of one key race to one row (ADR-0003, a structural constraint).
		"key_hash " + t.id + " NOT NULL PRIMARY KEY",
		// dkey is the key as given, for an operator reading the table.
		"dkey " + t.text + " NOT NULL",
		// fails is the count of consecutive failures; Succeed sets it to 0.
		"fails " + t.int + " NOT NULL",
		// disabled is 1 while the key is switched off.
		"disabled " + t.int + " NOT NULL",
		// tripped is 1 when the row's last Fail is the one that switched
		// the key off: the upsert computes it from the old row, which is
		// how Fail learns newly without RETURNING (MySQL has none).
		"tripped " + t.int + " NOT NULL",
		// updated_at is the store's clock at the last write, Unix
		// nanoseconds; informational.
		"updated_at " + t.int + " NOT NULL",
	}}}
}

// fairDefs are migration 011's tables.
func fairDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblFairKeys, lines: []string{
		"workflow " + t.name + " NOT NULL",
		"fkey " + t.name + " NOT NULL",
		"pass " + t.int + " NOT NULL",
		// One pass per key of a workflow: the admission upserts it under
		// the workflow's lock row.
		"PRIMARY KEY (workflow, fkey)",
	}}, {stem: tblRunFair, lines: []string{
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
		"workflow " + t.name + " NOT NULL",
		"fair " + t.int + " NOT NULL",
	}, indexes: []index{{"order", "workflow, fair"}}}}
}

// holdDefs are migration 013's table. n is bumped by every claim and
// park, so each write takes the row's lock even when nothing else
// changes.
func holdDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunHold, lines: []string{
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
		"parked " + t.int + " NOT NULL",
		"n " + t.int + " NOT NULL",
	}, indexes: []index{{"parked", "parked"}}}}
}

// inboxMigrations is every Inbox schema change, in order, under the same
// rules as migrations: never edit a released one, append a new one.
func (s *store) inboxMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(InboxMigrationOwner), Name: "001_inbox", Script: s.script(s.render(inboxDefs(typesFor(s.engine))))},
	}
}

// inboxDefs is Inbox's table. Its rendered text is frozen once released,
// like ddl.
func inboxDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblInbox, lines: []string{
		// key_hash is the SHA-256 in hex of workflow.InboxKey.String(). One
		// row per consumer and message: the primary key is what makes two
		// first claims of one message race to one row (ADR-0003, a
		// structural constraint).
		"key_hash " + t.id + " PRIMARY KEY",
		// consumer and msg_id are the key's parts, kept readable for an
		// operator; lookups go by key_hash only.
		"consumer " + t.text + " NOT NULL",
		"msg_id " + t.text + " NOT NULL",
		// state is held (a claim is processing it) or done.
		"state " + t.short + " NOT NULL",
		// token fences a claim: Complete and Release act only for the
		// claim that holds the row.
		"token " + t.id + " NOT NULL",
		// until_ns is when the claim's lease or the done entry's keep
		// ends, in Unix nanoseconds of the caller's now.
		"until_ns " + t.int + " NOT NULL",
	}, indexes: []index{{name: "until", cols: "until_ns"}}}}
}

// journalMigrations is every JournalStore schema change, in order, under
// the same rules as migrations: never edit a released one, append a new one.
func (s *store) journalMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(JournalMigrationOwner), Name: "001_journal", Script: s.script(s.render(journalDefs(typesFor(s.engine))))},
	}
}

// journalDefs is JournalStore's table. Its rendered text is frozen once
// released, like ddl.
func journalDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblJournal, lines: []string{
		"run_id " + t.id + " NOT NULL",
		// jkey is the key Memo built (step name length, step, memo name).
		// It is hashed like unique_locks' keys: the key is as long as the
		// step name and the memo name together, past any indexable width.
		"key_hash " + t.id + " NOT NULL",
		"jkey " + t.text + " NOT NULL",
		"val " + t.blob + " NOT NULL",
		// One entry per (run, key): Save of a key replaces its entry, and
		// two first Saves of one key race to one row (ADR-0003, a
		// structural constraint).
		"PRIMARY KEY (run_id, key_hash)",
	}}}
}

// leaderDefs is the leader table of migration 007.
func leaderDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblLeaders, lines: []string{
		// One row per role; the holder leads while lease_until is ahead.
		"name " + t.name + " NOT NULL PRIMARY KEY",
		// holder is the leading node's id; empty when nobody ever led.
		"holder " + t.name + " NOT NULL",
		// lease_until is the holder's lease end, Unix nanoseconds on the
		// lease clock; 0 after a resignation.
		"lease_until " + t.int + " NOT NULL",
		// term counts changes of holder: a fencing token that grows each
		// time leadership moves.
		"term " + t.int + " NOT NULL",
	}}}
}

// lineageMigrations is every LineageStore schema change, in order, under
// the same rules as migrations: never edit a released one, append a new
// one.
func (s *LineageStore) lineageMigrations() []migrate.Migration {
	stmts := s.st.render(lineageDefs(typesFor(s.st.engine)))
	for i, q := range stmts {
		stmts[i] = s.st.legacyNames.Replace(q)
	}
	return []migrate.Migration{
		{Owner: s.st.owner(LineageMigrationOwner), Name: "001_lineage", Script: s.st.script(stmts)},
	}
}

// lineageDefs is LineageStore's table. Its rendered text is frozen once
// released, like ddl.
func lineageDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblLineage, lines: []string{
		// id orders records by recording: Find breaks ties of At by it,
		// latest first.
		"id " + t.serial,
		// ident is the SHA-256 in hex of the identifying fields. Its
		// unique constraint is what makes Record idempotent across
		// processes (ADR-0003, a structural constraint): the second
		// insert of one fact loses.
		"ident " + t.id + " NOT NULL",
		"kind " + t.name + " NOT NULL",
		// ds_hash is the SHA-256 in hex of the dataset, the indexed
		// form: a dataset name (an S3 prefix, a URI) can be longer than
		// an indexable column; dataset keeps the name as given.
		"ds_hash " + t.id + " NOT NULL",
		"dataset " + t.text + " NOT NULL",
		"version " + t.text + " NOT NULL",
		// run and trig are indexed (Outputs and Inputs, a trigger's last
		// consumed version); workflow and step are only returned.
		"run " + t.name + " NOT NULL",
		"workflow " + t.text + " NOT NULL",
		"step " + t.text + " NOT NULL",
		"trig " + t.name + " NOT NULL",
		// meta is Lineage.Meta as a JSON object, empty for a nil map.
		"meta " + t.text + " NOT NULL",
		// at_s and at_n are Lineage.At in Unix seconds and the
		// nanoseconds within the second.
		"at_s " + t.int + " NOT NULL",
		"at_n " + t.int + " NOT NULL",
		"UNIQUE (ident)",
	}, indexes: []index{
		{"dataset", "ds_hash, kind, at_s, at_n, id"},
		{"run", "run, at_s, at_n, id"},
		{"trig", "trig, ds_hash, at_s, at_n, id"},
	}}}
}

// migrations is every schema change, in the order it applies. It is the one
// place the schema's history lives.
//
// Never edit a migration once it has been released: the ledger stores each
// one's checksum, and an edited script fails Migrate with
// migrate.ErrChecksumMismatch on every database that already applied it.
// Change the schema by appending a new, numbered migration. Each script must
// also be safe to run twice (IF NOT EXISTS forms), because MySQL commits DDL
// implicitly: a failure part-way leaves the change without its ledger row and
// the next Migrate runs it again.
//
//ds:def id=sql-store-migrations-sysbsdpd owner=@khanakia stability=stable
func (s *store) migrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(MigrationOwner), Name: "001_initial", Script: s.script(s.ddl())},
		{Owner: s.owner(MigrationOwner), Name: "002_schedule_misfire", Script: s.script(s.render(misfireDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "003_queues_admin", Script: s.script(append(s.render(adminDefs(typesFor(s.engine))), backfillRunExt))},
		{Owner: s.owner(MigrationOwner), Name: "004_run_states_chain", Script: s.script(append(s.render(statesChainDefs(typesFor(s.engine))), discardedStatus))},
		// 005's backfill decodes each run's JSON labels, which no statement
		// does portably, so it runs in Go: Client.IndexLabels, called by
		// Migrate after this script.
		{Owner: s.owner(MigrationOwner), Name: "005_run_labels", Script: s.script(s.render(labelDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "006_schedule_history", Script: s.script(append(s.render(historyDefs(typesFor(s.engine))), backfillScheduleLast))},
		{Owner: s.owner(MigrationOwner), Name: "007_leader_archive", Script: s.script(s.render(append(leaderDefs(typesFor(s.engine)), archiveDefs(typesFor(s.engine))...)))},
		{Owner: s.owner(MigrationOwner), Name: "008_run_info_nodes", Script: s.script(append(s.render(runInfoDefs(typesFor(s.engine))), backfillRunInfo))},
		{Owner: s.owner(MigrationOwner), Name: "009_schedule_tenant", Script: s.script(s.render(scheduleTenantDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "010_run_version", Script: s.script(s.render(runVersionDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "011_fair_turns", Script: s.script(s.render(fairDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "012_concurrency_limits", Script: s.script(s.render(limitDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "013_run_hold", Script: s.script(s.render(holdDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "014_checkpoints_coalesce_schedule_idempotency", Script: s.script(s.render(gapDefs(typesFor(s.engine))))},
		{Owner: s.owner(MigrationOwner), Name: "015_run_scopes", Script: s.script(s.render(scopeDefs(typesFor(s.engine))))},
	}
}

// uniqueMigrations is every UniqueStore schema change, in order, under the
// same rules as migrations: never edit a released one, append a new one.
func (s *store) uniqueMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(UniqueMigrationOwner), Name: "001_unique", Script: s.script(s.render(uniqueDefs(typesFor(s.engine))))},
		{Owner: s.owner(UniqueMigrationOwner), Name: "002_unique_holder", Script: s.script(s.render(uniqueHolderDefs(typesFor(s.engine))))},
	}
}

// script turns statement texts into a transactional ddl.Script, table names
// resolved for this prefix and dialect. Every statement here is
// transactional on Postgres and SQLite, so a migration and its ledger row
// commit together there.
func (s *store) script(stmts []string) ddl.Script {
	out := make(ddl.Script, len(stmts))
	for i, q := range stmts {
		out[i] = ddl.Statement{SQL: s.legacyText(q), Transactional: true}
	}
	return out
}

func (s *store) outputMigrations() []migrate.Migration {
	return []migrate.Migration{
		{Owner: s.owner(OutputMigrationOwner), Name: "001_output", Script: s.script(s.render(outputDefs(typesFor(s.engine))))},
	}
}

// outputDefs is OutputStore's table. Its rendered text is frozen once
// released, like ddl.
func outputDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblOutputs, lines: []string{
		// id orders a run's attempts as they were delivered.
		"id " + t.serial,
		"run_id " + t.id + " NOT NULL",
		"step " + t.name + " NOT NULL",
		"attempt " + t.int + " NOT NULL",
		// started_at and finished_at are Unix nanoseconds.
		"started_at " + t.int + " NOT NULL",
		"finished_at " + t.int + " NOT NULL",
		"body " + t.text + " NOT NULL",
		"truncated " + t.int + " NOT NULL",
		"err " + t.text + " NOT NULL",
	}, indexes: []index{{"run", "run_id, id"}, {"finished", "finished_at"}}}}
}

// runInfoDefs is the tables of migration 008. New tables, not columns, for
// the reason adminDefs gives.
func runInfoDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunInfo, lines: []string{
		// One row per run, written with it (backfilled by 008 for older
		// runs), so later writes are updates.
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
		// tenant is Job.Tenant; empty: none.
		"tenant " + t.name + " NOT NULL",
		// output is workflow.RunOutput, written when the run succeeds;
		// has_output tells a stored empty output from none.
		"output " + t.blob,
		"has_output " + t.int + " NOT NULL",
		// progress is the latest workflow.Progress as JSON; NULL: none.
		"progress " + t.text,
		// nodes is a JSON array of the node ids that claimed an attempt of
		// the run, in first-claim order (RunInfo.AttemptedBy).
		"nodes " + t.text + " NOT NULL",
		// deadline is when Workflow.RunTimeout fails the run, Unix
		// nanoseconds on the scheduling clock, set at admission; 0: none.
		"deadline " + t.int + " NOT NULL",
		// timeout names the deadline that failed the run (timeout.go);
		// empty when it did not fail on one.
		"timeout " + t.short + " NOT NULL",
	}, indexes: []index{{"tenant", "tenant"}}}, {stem: tblAttemptNode, lines: []string{
		// The node that ran each attempt recorded in attempt_errors.
		"run_id " + t.id + " NOT NULL",
		"step " + t.name + " NOT NULL",
		"attempt " + t.int + " NOT NULL",
		"node " + t.name + " NOT NULL",
		"PRIMARY KEY (run_id, step, attempt)",
	}}, {stem: tblStepCancel, lines: []string{
		// One row per running step CancelStep asked to stop, deleted when
		// the attempt's outcome is written.
		"step_id " + t.id + " NOT NULL PRIMARY KEY",
	}}, scheduleSpecDefs(t)[0], {stem: tblNodes, lines: []string{
		// One row per running client (WithNodeID), refreshed by its
		// dispatcher; rows silent for an hour are pruned.
		"id " + t.name + " NOT NULL PRIMARY KEY",
		"mode " + t.short + " NOT NULL",
		// queues is a JSON array of the queue names served; empty: all.
		"queues " + t.text + " NOT NULL",
		"workers " + t.int + " NOT NULL",
		"running " + t.int + " NOT NULL",
		"started_at " + t.int + " NOT NULL",
		"last_seen " + t.int + " NOT NULL",
	}}}
}

// backfillRunInfo gives every run written before 008 its run_info row.
// Safe to run twice: it inserts only the missing rows.
const backfillRunInfo = "INSERT INTO {run_info} (run_id, tenant, output, has_output, progress, nodes, deadline, timeout)" +
	" SELECT id, '', NULL, 0, NULL, '[]', 0, '' FROM {runs} WHERE id NOT IN (SELECT run_id FROM {run_info})"

// scheduleSpecDefs is the schedule_spec table of migration 008.
func scheduleSpecDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblScheduleSpec, lines: []string{
		"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
		// seconds is 1 when the expression has a seconds field first
		// (Schedule.Seconds, parsed with cron.ParseSeconds).
		"seconds " + t.int + " NOT NULL",
		// active_from and active_until are Schedule.Active, Unix
		// nanoseconds; 0: unbounded on that side.
		"active_from " + t.int + " NOT NULL",
		"active_until " + t.int + " NOT NULL",
		// keep_runs is Schedule.KeepRuns; 0 keeps every run.
		"keep_runs " + t.int + " NOT NULL",
	}}}
}

// sqlTypes is one engine's spelling of the few column kinds the tables use.
type sqlTypes struct {
	id     string // a generated id (run, step, schedule, lease token)
	name   string // an indexed short text: workflow, step, event name or key
	short  string // a closed-set status word
	blob   string // payloads and step outputs, any size
	text   string // labels (JSON) and error messages, unindexed
	int    string // 64-bit integer: Unix nanoseconds, counters, flags
	serial string // an auto-numbered 64-bit primary key
	suffix string // ends every CREATE TABLE
	// inlineIndex is true when secondary indexes are declared inside
	// CREATE TABLE (MySQL, which has no CREATE INDEX IF NOT EXISTS).
	inlineIndex bool
}

func typesFor(engine string) sqlTypes {
	switch engine {
	case enginePostgres:
		return sqlTypes{id: "VARCHAR(64)", name: "VARCHAR(191)", short: "VARCHAR(16)", blob: "BYTEA", text: "TEXT",
			int: "BIGINT", serial: "BIGSERIAL PRIMARY KEY"}
	case engineMySQL:
		// utf8mb4_bin: names and keys compare byte for byte, so the event
		// key "Order-1" never matches "order-1" the way MySQL's default
		// collation would.
		return sqlTypes{id: "VARCHAR(64)", name: "VARCHAR(191)", short: "VARCHAR(16)", blob: "LONGBLOB", text: "LONGTEXT",
			int: "BIGINT", serial: "BIGINT AUTO_INCREMENT PRIMARY KEY",
			suffix: " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", inlineIndex: true}
	default: // SQLite
		return sqlTypes{id: "TEXT", name: "TEXT", short: "TEXT", blob: "BLOB", text: "TEXT",
			int: "INTEGER", serial: "INTEGER PRIMARY KEY AUTOINCREMENT"}
	}
}

// index is one secondary index of a table.
type index struct {
	name string
	cols string
}

// tableDef is one table: its column and constraint lines and its secondary
// indexes.
type tableDef struct {
	stem    string
	lines   []string
	indexes []index
}

// tableDefs is the whole schema. Times are BIGINT Unix nanoseconds (UTC by
// definition), so no engine's date type, precision or time-zone handling
// can shift a due time. Every unique constraint here is a correctness
// guard, not business validation; the comment on each says what it
// guarantees.
func tableDefs(t sqlTypes) []tableDef {
	return []tableDef{
		{stem: tblRuns, lines: []string{
			// seq orders runs first come, first served across nodes.
			"seq " + t.serial,
			"id " + t.id + " NOT NULL",
			"scheduled_id " + t.id,
			"workflow " + t.name + " NOT NULL",
			"payload " + t.blob,
			"labels " + t.text + " NOT NULL",
			// idem_active holds the idempotency key while the run is not
			// terminal and NULL after, so the unique constraint below holds a
			// key exactly as long as Client.Enqueue documents.
			"idem_active " + t.name,
			"priority " + t.int + " NOT NULL",
			"bucket " + t.name + " NOT NULL",
			"rate_keys " + t.text + " NOT NULL",
			// status is one of the run* constants (sqlstore.go).
			"status " + t.short + " NOT NULL",
			"run_at " + t.int + " NOT NULL",
			// sig_floor is the highest signal id when the run was enqueued:
			// the run takes only signals above it (the Signal look-back).
			"sig_floor " + t.int + " NOT NULL",
			"created_at " + t.int + " NOT NULL",
			"finished_at " + t.int + " NOT NULL",
			"err " + t.text,
			"fail_step " + t.name,
			"fail_input " + t.blob,
			"fail_token " + t.id,
			"fail_until " + t.int + " NOT NULL",
			"notified " + t.int + " NOT NULL",
			"notify_until " + t.int + " NOT NULL",
			"ver " + t.int + " NOT NULL",
			"UNIQUE (id)",
			"UNIQUE (scheduled_id)",
			"UNIQUE (workflow, idem_active)",
		}, indexes: []index{{"status", "status, workflow"}}},
		{stem: tblSteps, lines: []string{
			"id " + t.id + " NOT NULL PRIMARY KEY",
			"run_id " + t.id + " NOT NULL",
			"run_seq " + t.int + " NOT NULL",
			"workflow " + t.name + " NOT NULL",
			"name " + t.name + " NOT NULL",
			// status is one of the step* constants (sqlstore.go).
			"status " + t.short + " NOT NULL",
			"in_data " + t.blob,
			"out_data " + t.blob,
			// attempts counts executions started (StepInfo.Attempt);
			// failures counts attempts that returned an error, which is what
			// the retry policy is checked against.
			"attempts " + t.int + " NOT NULL",
			"failures " + t.int + " NOT NULL",
			// reclaims counts how often this attempt's lease expired and
			// another client took the step over (its worker died); past
			// WithMaxReclaims the attempt fails instead of running again.
			"reclaims " + t.int + " NOT NULL",
			// due is when a ready step may be claimed, when a sleep ends, or
			// when a wait expires (0: never).
			"due " + t.int + " NOT NULL",
			"lease_token " + t.id,
			"lease_until " + t.int + " NOT NULL",
			"priority " + t.int + " NOT NULL",
			"wait_event " + t.name + " NOT NULL",
			"wait_key " + t.name + " NOT NULL",
			"UNIQUE (run_id, name)",
		}, indexes: []index{{"claim", "status, due"}, {"lease", "lease_token"}}},
		{stem: tblSignals, lines: []string{
			"id " + t.serial,
			"name " + t.name + " NOT NULL",
			"ev_key " + t.name + " NOT NULL",
			"payload " + t.blob,
			"created_at " + t.int + " NOT NULL",
		}, indexes: []index{{"match", "name, ev_key"}}},
		{stem: tblConsumed, lines: []string{
			"run_id " + t.id + " NOT NULL",
			"signal_id " + t.int + " NOT NULL",
			// One run never takes the same signal twice.
			"PRIMARY KEY (run_id, signal_id)",
		}},
		{stem: tblSchedules, lines: []string{
			"id " + t.id + " NOT NULL PRIMARY KEY",
			"workflow " + t.name + " NOT NULL",
			"name " + t.name + " NOT NULL",
			"cron " + t.name + " NOT NULL",
			"location " + t.name + " NOT NULL",
			"in_data " + t.blob,
			"labels " + t.text + " NOT NULL",
			"next_fire " + t.int + " NOT NULL",
			"active " + t.int + " NOT NULL",
			"declared " + t.int + " NOT NULL",
		}},
		{stem: tblTicks, lines: []string{
			"schedule_id " + t.id + " NOT NULL",
			"fire_at " + t.int + " NOT NULL",
			"run_id " + t.id + " NOT NULL",
			// One row per tick: the node whose insert wins fires it, so a
			// tick runs once however many nodes see it due.
			"PRIMARY KEY (schedule_id, fire_at)",
		}},
		{stem: tblLocks, lines: []string{
			"name " + t.name + " NOT NULL PRIMARY KEY",
			"n " + t.int + " NOT NULL",
		}},
		{stem: tblStarts, lines: []string{
			"id " + t.serial,
			"workflow " + t.name + " NOT NULL",
			"lim " + t.int + " NOT NULL",
			"rkey " + t.name + " NOT NULL",
			"started_at " + t.int + " NOT NULL",
		}, indexes: []index{{"window", "workflow, lim, rkey, started_at"}}},
		{stem: tblBatches, lines: []string{
			"id " + t.name + " NOT NULL PRIMARY KEY",
			// doc is the batch.State as JSON; ver is bumped first by every
			// Update, which is how Update locks the row (BatchStore).
			"doc " + t.text + " NOT NULL",
			"ver " + t.int + " NOT NULL",
			// finished is 1 once the batch is closed (!State.Open(): every job
			// ended and no callback is pending), so Unfinished and the
			// retention guard read an index, not every document.
			"finished " + t.int + " NOT NULL",
		}, indexes: []index{{"open", "finished"}}},
	}
}

// ddl returns the statements that create the version-one schema when it is
// missing. It is the script of migration 001_initial (migrations.go), so its
// text is frozen: a later schema change is a new migration, never an edit
// here, or every database that applied 001 fails Migrate on its checksum.
func (s *store) ddl() []string { return s.render(tableDefs(typesFor(s.engine))) }

// uniqueDefs is UniqueStore's table, created by its own migration list
// (uniqueMigrations), so a database used only for uniqueness locks gets
// only this table. Its rendered text is frozen once released, like ddl.
func uniqueDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblUnique, lines: []string{
		// key_hash is the SHA-256 of the key in hex: a fixed-width primary
		// key, so a key of any length fits every engine's index limit. The
		// primary key is the lock itself: one holder per key (ADR-0003, a
		// structural constraint).
		"key_hash " + t.id + " NOT NULL PRIMARY KEY",
		// ukey is the key as given, for an operator reading the table.
		"ukey " + t.text + " NOT NULL",
		"owner " + t.text + " NOT NULL",
		// expires is when the lock frees by itself (Unix nanoseconds on the
		// store's clock); the key is held while now < expires.
		"expires " + t.int + " NOT NULL",
	}, indexes: []index{{"expires", "expires"}}}}
}

// misfireDefs is the table of migration 002_schedule_misfire: one row per
// schedule (declared or Client.Schedule) whose workflow.Misfire is not the
// default. It is a table of its own rather than new columns on schedules
// because CREATE TABLE IF NOT EXISTS is safe to run twice on every engine,
// which an ALTER TABLE ADD COLUMN is not on MySQL (whose DDL commits
// implicitly, so a failed migration re-runs). Its rendered text is frozen
// once released, like ddl.
func misfireDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblMisfire, lines: []string{
		// One policy per schedule.
		"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
		// policy is a workflow.MisfirePolicy, never empty here.
		"policy " + t.short + " NOT NULL",
		// within_ns is Misfire.Within in nanoseconds (0: no limit).
		"within_ns " + t.int + " NOT NULL",
		// max_fires is Misfire.Max (0 unless MisfireFireAll).
		"max_fires " + t.int + " NOT NULL",
	}}}
}

// adminDefs is the tables of migration 003_queues_admin: queues, per-run
// retry policies, discards, attempt counts for Until and MaxErrors, pauses
// and schedule windows. Like 002 they are new tables rather than new
// columns, because CREATE TABLE IF NOT EXISTS is safe to run twice on every
// engine and MySQL has no ADD COLUMN IF NOT EXISTS. A run or schedule
// written before 003 has no row in them and reads as the defaults (the
// default queue, no retry override, no windows), so the statements that
// read them LEFT JOIN or COALESCE. Its rendered text is frozen once
// released, like ddl.
func adminDefs(t sqlTypes) []tableDef {
	return []tableDef{
		{stem: tblRunExt, lines: []string{
			// One row per run, written with the run.
			"run_id " + t.id + " NOT NULL PRIMARY KEY",
			// queue is workflow.EffectiveQueue of the run, fixed at enqueue.
			"queue " + t.name + " NOT NULL",
			// idem_key is the run's idempotency key as given (NULL: none).
			// runs.idem_active drops it when the run ends; RunRetrier takes
			// it again from here.
			"idem_key " + t.name,
			// retry is Job.Retry as JSON (retryDoc); NULL means no override.
			"retry " + t.text,
			// started_at is when the run's first step attempt was claimed
			// (0: none yet), RunInfo.StartedAt.
			"started_at " + t.int + " NOT NULL",
			// discarded is 1 when a step ended the run with workflow.Discard.
			"discarded " + t.int + " NOT NULL",
		}, indexes: []index{{"queue", "queue"}}},
		{stem: tblStepExt, lines: []string{
			// One row per step that has failed at least once.
			"step_id " + t.id + " NOT NULL PRIMARY KEY",
			// errors counts failures that were not releases
			// (workflow.Attempts.Errors, for RetryPolicy.MaxErrors).
			"errors " + t.int + " NOT NULL",
			// first_at is when the step's first attempt started
			// (workflow.Attempts.First, for RetryPolicy.Until).
			"first_at " + t.int + " NOT NULL",
		}},
		{stem: tblPauses, lines: []string{
			// kind is one of the pause* constants (pause.go); name is the
			// workflow or queue, empty for the kinds that target everything.
			"kind " + t.short + " NOT NULL",
			"name " + t.name + " NOT NULL",
			// One row per paused target, so Pause is idempotent.
			"PRIMARY KEY (kind, name)",
		}},
		{stem: tblScheduleExt, lines: []string{
			// One row per schedule that has windows or a pause.
			"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
			// windows is workflow.Windows as JSON; empty: none.
			"windows " + t.text + " NOT NULL",
			// paused is 1 while SchedulePauser holds this schedule.
			"paused " + t.int + " NOT NULL",
		}},
	}
}

// backfillRunExt gives every run written before 003 its run_ext row (the
// default queue, its idempotency key while it holds one). It is part of
// 003's script and safe to run twice: it inserts only the missing rows.
const backfillRunExt = "INSERT INTO {run_ext} (run_id, queue, idem_key, retry, started_at, discarded)" +
	" SELECT id, '" + workflow.DefaultQueue + "', idem_active, NULL, 0, 0 FROM {runs} WHERE id NOT IN (SELECT run_id FROM {run_ext})"

// statesChainDefs is the tables of migration 004_run_states_chain: the
// rest of a run's job chain (workflow.Job.Chain plus the edits its steps
// made), one row per run that has one, and the error of each step's last
// failed attempt that is retried (RunInfo.Error while the run is
// StatusRetrying). New tables, not columns, for the reason adminDefs gives.
// Their rendered text is frozen once released, like ddl.
func statesChainDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblStepErr, lines: []string{
		// One row per step whose last attempt failed and was retried,
		// rewritten by each such failure.
		"step_id " + t.id + " NOT NULL PRIMARY KEY",
		// err is that attempt's error message.
		"err " + t.text + " NOT NULL",
	}}, {stem: tblRunChain, lines: []string{
		// One chain per run.
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
		// chain is the jobs as JSON (chainDoc), in the order they run.
		"chain " + t.text + " NOT NULL",
		// next_wf is empty while the run has not succeeded. Once it has and
		// its next job's workflow was not registered on the client that
		// finished it, next_wf names that workflow, and a client that
		// registers it hands the chain on.
		"next_wf " + t.name + " NOT NULL",
	}, indexes: []index{{"next", "next_wf"}}}}
}

// discardedStatus is the data half of migration 004: runs that earlier
// releases ended with workflow.Discard were stored cancelled with
// run_ext.discarded = 1; they become runDiscarded, so a status filter and
// Status read them the way runs discarded from now on read. Safe to run
// twice: a second run finds no such cancelled row.
const discardedStatus = "UPDATE {runs} SET status = '" + runDiscarded + "' WHERE status = '" + runCancelled +
	"' AND id IN (SELECT run_id FROM {run_ext} WHERE discarded = 1)"

// labelDefs is the table of migration 005_run_labels: the label index, one
// row per (key, value) of a run's Job.Labels, each cut to labelIndexWidth
// characters (labels.go). RunQuery.Labels filters through its (lkey, lval)
// index; runs.labels stays the exact copy RunInfo.Labels is read from. Its
// rendered text is frozen once released, like ddl.
func labelDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunLabels, lines: []string{
		"run_id " + t.id + " NOT NULL",
		"lkey " + t.name + " NOT NULL",
		"lval " + t.name + " NOT NULL",
		// One row per indexed pair of a run, so the backfill that rewrites a
		// run's rows can never leave two copies of one pair. Not
		// (run_id, lkey): two long keys may share their indexed prefix.
		"PRIMARY KEY (run_id, lkey, lval)",
	}, indexes: []index{{"kv", "lkey, lval, run_id"}}}}
}

// historyDefs is the tables of migration 006_schedule_history: each
// schedule's overlap policy and last fire (CR-02, CR-20) and the bounded
// history of failed attempts of each run (RL-19), and the marker of runs
// ended by ForceFail (WX-11). New tables, not columns,
// for the reason adminDefs gives. Their rendered text is frozen once
// released, like ddl.
func historyDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblScheduleLast, lines: []string{
		// One row per schedule, written with it (and backfilled by 006 for
		// older ones), so a fire only ever updates it.
		"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
		// overlap is the workflow.OverlapPolicy; empty means allow.
		"overlap " + t.short + " NOT NULL",
		// last_fire is when the schedule last fired (tick or trigger), Unix
		// nanoseconds on the scheduling clock; 0: never.
		"last_fire " + t.int + " NOT NULL",
		// last_run is the run that fire enqueued; empty: none. A fire moves
		// it with a compare-and-set on the value its overlap decision read,
		// so two fires deciding at once cannot both start a run.
		"last_run " + t.id + " NOT NULL",
	}}, {stem: tblAttemptErr, lines: []string{
		"id " + t.serial,
		"run_id " + t.id + " NOT NULL",
		"step " + t.name + " NOT NULL",
		// attempt is StepInfo.Attempt of the failed execution.
		"attempt " + t.int + " NOT NULL",
		"err " + t.text + " NOT NULL",
		// stack is workflow.StackOf the error; empty when it has none.
		"stack " + t.text + " NOT NULL",
		// at is when the failure was written, on the scheduling clock.
		"at " + t.int + " NOT NULL",
	}, indexes: []index{{"run", "run_id, id"}}}, {stem: tblRunForced, lines: []string{
		// One row per run whose failure ForceFail wrote: the explicit flag
		// that makes its error match workflow.ErrForced. Never inferred
		// from the error text, which a step's own error could imitate.
		// Removed when the run is retried, force-completed or deleted.
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
	}}}
}

// backfillScheduleLast gives every schedule written before 006 its
// schedule_last row (allow, never fired). Safe to run twice: it inserts
// only the missing rows.
const backfillScheduleLast = "INSERT INTO {schedule_last} (schedule_id, overlap, last_fire, last_run)" +
	" SELECT id, '', 0, '' FROM {schedules} WHERE id NOT IN (SELECT schedule_id FROM {schedule_last})"

// render turns table definitions into CREATE TABLE and CREATE INDEX
// statements for this engine.
func (s *store) render(defs []tableDef) []string {
	t := typesFor(s.engine)
	var out []string
	for _, td := range defs {
		lines := td.lines
		if t.inlineIndex {
			for _, ix := range td.indexes {
				lines = append(lines, "INDEX "+s.d.QuoteIdent(s.prefix+s.formerStems[td.stem]+"_"+ix.name)+" ("+ix.cols+")")
			}
		}
		out = append(out, "CREATE TABLE IF NOT EXISTS {"+s.formerStems[td.stem]+"} (\n\t"+strings.Join(lines, ",\n\t")+"\n)"+t.suffix)
		if !t.inlineIndex {
			for _, ix := range td.indexes {
				out = append(out, "CREATE INDEX IF NOT EXISTS "+s.d.QuoteIdent(s.prefix+s.formerStems[td.stem]+"_"+ix.name)+" ON {"+s.formerStems[td.stem]+"} ("+ix.cols+")")
			}
		}
	}
	return out
}

// scopeDefs are migration 015's table.
func scopeDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunScopes, lines: []string{
		"run_id " + t.id + " NOT NULL",
		"scope " + t.name + " NOT NULL",
		"lkey " + t.name + " NOT NULL",
		// One key per scope of a run: a rewrite replaces it.
		"PRIMARY KEY (run_id, scope)",
	}, indexes: []index{{"bucket", "scope, lkey"}}}}
}

// scheduleTenantDefs is migration 009's table: Schedule.Tenant, one row
// per schedule that sets one. A side table rather than a column on
// schedules, because an ALTER TABLE ADD COLUMN cannot be written to run
// twice on MySQL (its DDL commits implicitly, so a failed migration is
// re-run), and a schedule without a row simply has no tenant.
func scheduleTenantDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblScheduleTenant, lines: []string{
		"schedule_id " + t.id + " NOT NULL PRIMARY KEY",
		// tenant is Schedule.Tenant, the Job.Tenant of every run the
		// schedule fires or is triggered to run; never empty here.
		"tenant " + t.name + " NOT NULL",
	}}}
}

// uniqueHolderDefs is the unique_holders table.
func uniqueHolderDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblUniqueHolder, lines: []string{
		// One row per held key whose run was recorded. owner repeats the
		// lock's owner: a row whose owner no longer holds the lock (it
		// expired and was taken over) is ignored and replaced.
		"key_hash " + t.id + " NOT NULL PRIMARY KEY",
		"owner " + t.text + " NOT NULL",
		"run_id " + t.id + " NOT NULL",
		"scheduled_id " + t.id + " NOT NULL",
	}}}
}

// runVersionDefs is migration 010's table. Its rendered text is frozen
// once released, like ddl.
func runVersionDefs(t sqlTypes) []tableDef {
	return []tableDef{{stem: tblRunVersion, lines: []string{
		"run_id " + t.id + " NOT NULL PRIMARY KEY",
		// version is the run's Workflow.Version, never zero here (zero is
		// no row).
		"version " + t.int + " NOT NULL",
	}}}
}
