-- ubgo/workflow/sqlstore/v3 on sqlite, generation 1

CREATE TABLE "flow_buckets" ("key_hash" TEXT NOT NULL, "bkey" TEXT NOT NULL, "level" REAL NOT NULL, "at" INTEGER NOT NULL, "empty_by" INTEGER NOT NULL, PRIMARY KEY ("key_hash"));

CREATE INDEX "flowbucket_empty_by" ON "flow_buckets" ("empty_by");

CREATE TABLE "flow_flow_nodes" ("flow" TEXT NOT NULL, "node" TEXT NOT NULL, "seen" INTEGER NOT NULL, "served" TEXT NOT NULL, PRIMARY KEY ("flow", "node"));

CREATE TABLE "flow_flows" ("name" TEXT NOT NULL, "mode" TEXT NOT NULL, "current_v" INTEGER NOT NULL, "ramp" INTEGER NOT NULL, "ramp_pct" INTEGER NOT NULL, "rev" INTEGER NOT NULL, "live_within" INTEGER NOT NULL, "defaults" TEXT NOT NULL, "vlog" TEXT NOT NULL, PRIMARY KEY ("name"));

CREATE TABLE "flow_gone" ("run" TEXT NOT NULL, "ended_at" INTEGER NOT NULL, PRIMARY KEY ("run"));

CREATE TABLE "flow_group_ends" ("parent" TEXT NOT NULL, "grp_hash" TEXT NOT NULL, "idx" INTEGER NOT NULL, "src" TEXT NOT NULL, "data" BLOB NOT NULL, PRIMARY KEY ("parent", "grp_hash", "idx"));

CREATE TABLE "flow_group_parts" ("parent" TEXT NOT NULL, "grp_hash" TEXT NOT NULL, "part" INTEGER NOT NULL, "size" INTEGER NOT NULL, "ended" INTEGER NOT NULL, PRIMARY KEY ("parent", "grp_hash", "part"));

CREATE TABLE "flow_groups" ("parent" TEXT NOT NULL, "grp_hash" TEXT NOT NULL, "grp" TEXT NOT NULL, "size" INTEGER NOT NULL, "parts" INTEGER NOT NULL, "filled" INTEGER NOT NULL, "closed" INTEGER NOT NULL, PRIMARY KEY ("parent", "grp_hash"));

CREATE TABLE "flow_limits" ("key_hash" TEXT NOT NULL, "lkey" TEXT NOT NULL, "max_runs" INTEGER NOT NULL, "no_limit" INTEGER NOT NULL, "by_code" INTEGER NOT NULL, "held" INTEGER NOT NULL, "rewake" INTEGER NOT NULL, PRIMARY KEY ("key_hash"));

CREATE INDEX "flowlimit_rewake" ON "flow_limits" ("rewake");

CREATE TABLE "flow_meta" ("id" INTEGER NOT NULL, "n" INTEGER NOT NULL, PRIMARY KEY ("id"));

CREATE TABLE "flow_pauses" ("queue" TEXT NOT NULL, "flow" TEXT NOT NULL, "at" INTEGER NOT NULL, PRIMARY KEY ("queue", "flow"));

CREATE TABLE "flow_records" ("run" TEXT NOT NULL, "rev" INTEGER NOT NULL, "data" BLOB NOT NULL, PRIMARY KEY ("run", "rev"));

CREATE TABLE "flow_run_labels" ("run" TEXT NOT NULL, "name" TEXT NOT NULL, "value" TEXT NOT NULL, PRIMARY KEY ("run", "name"));

CREATE INDEX "flowrunlabel_name_value_run" ON "flow_run_labels" ("name", "value", "run");

CREATE TABLE "flow_run_limits" ("run" TEXT NOT NULL, "key_hash" TEXT NOT NULL, "lkey" TEXT NOT NULL, "max_runs" INTEGER NOT NULL, "release_waiting" INTEGER NOT NULL, "held" INTEGER NOT NULL, "live" INTEGER NOT NULL, PRIMARY KEY ("run", "key_hash"));

CREATE INDEX "flowrunlimit_key_hash_live_held" ON "flow_run_limits" ("key_hash", "live", "held");

CREATE TABLE "flow_runs" ("id" TEXT NOT NULL, "flow" TEXT NOT NULL, "run_key" TEXT NOT NULL, "key_hash" TEXT, "key_ref" TEXT, "keep_key" INTEGER NOT NULL, "library" INTEGER NOT NULL, "status" TEXT NOT NULL, "pin" INTEGER NOT NULL, "queue" TEXT NOT NULL, "rank" INTEGER NOT NULL, "paused" INTEGER NOT NULL, "prune_wait" INTEGER, "old_gen" INTEGER, "let_go" INTEGER, "made_by" TEXT, "key_until" INTEGER, "blocked" TEXT, "woken" TEXT, "part" TEXT NOT NULL, "calls" INTEGER NOT NULL, "recheck_at" INTEGER, "timeout_from" INTEGER NOT NULL, "outside" INTEGER NOT NULL, "needs" TEXT NOT NULL, "wake_at" INTEGER, "claim_at" INTEGER, "due_at" INTEGER, "lease_until" INTEGER NOT NULL, "token" INTEGER NOT NULL, "holder" TEXT, "holds" INTEGER NOT NULL, "named" INTEGER NOT NULL, "cancel_asked" INTEGER NOT NULL, "dead_at" INTEGER, "parent" TEXT, "undo_of" TEXT, "source" TEXT NOT NULL, "tick" INTEGER NOT NULL, "created_at" INTEGER NOT NULL, "ended_at" INTEGER NOT NULL, "pruned" INTEGER NOT NULL, "state" BLOB NOT NULL, PRIMARY KEY ("id"));

CREATE UNIQUE INDEX "flow_runs_key_hash_key" ON "flow_runs" ("key_hash");

CREATE INDEX "flowrun_key_ref_created_at_id" ON "flow_runs" ("key_ref", "created_at", "id") WHERE "key_ref" IS NOT NULL;

CREATE INDEX "flowrun_queue_needs_flow_rank_pin_claim_at_id" ON "flow_runs" ("queue", "needs", "flow", "rank", "pin", "claim_at", "id") WHERE "claim_at" IS NOT NULL;

CREATE INDEX "flowrun_status_flow_pin_id_wake_at_due_at" ON "flow_runs" ("status", "flow", "pin", "id", "wake_at", "due_at");

CREATE INDEX "flowrun_queue_status" ON "flow_runs" ("queue", "status");

CREATE INDEX "flowrun_blocked_paused_part_rank_wake_at_id" ON "flow_runs" ("blocked", "paused", "part", "rank", "wake_at", "id") WHERE "blocked" IS NOT NULL;

CREATE INDEX "flowrun_woken_part" ON "flow_runs" ("woken", "part") WHERE "woken" IS NOT NULL;

CREATE INDEX "flowrun_dead_at_id" ON "flow_runs" ("dead_at", "id") WHERE "dead_at" IS NOT NULL;

CREATE INDEX "flowrun_parent_prune_wait_id" ON "flow_runs" ("parent", "prune_wait", "id") WHERE "parent" IS NOT NULL;

CREATE INDEX "flowrun_undo_of_prune_wait_id" ON "flow_runs" ("undo_of", "prune_wait", "id") WHERE "undo_of" IS NOT NULL;

CREATE INDEX "flowrun_made_by_key_until_id" ON "flow_runs" ("made_by", "key_until", "id") WHERE "made_by" IS NOT NULL;

CREATE INDEX "flowrun_status_pruned_prune_wait_ended_at_id" ON "flow_runs" ("status", "pruned", "prune_wait", "ended_at", "id");

CREATE INDEX "flowrun_old_gen_id" ON "flow_runs" ("old_gen", "id") WHERE "old_gen" IS NOT NULL;

CREATE TABLE "flow_schedules" ("flow" TEXT NOT NULL, "name" TEXT NOT NULL, "def" TEXT NOT NULL, "hash" TEXT NOT NULL, "revision" INTEGER NOT NULL, "next_at" INTEGER NOT NULL, "paused" INTEGER NOT NULL, "last_tick" INTEGER NOT NULL, "last_run" TEXT, "writes" INTEGER NOT NULL, PRIMARY KEY ("flow", "name"));

CREATE INDEX "flowschedule_next_at" ON "flow_schedules" ("next_at");
