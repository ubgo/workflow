-- ubgo/workflow/sqlstore/v3 on postgres, generation 1

CREATE TABLE "flow_buckets" ("key_hash" VARCHAR(64) NOT NULL, "bkey" TEXT NOT NULL, "level" DOUBLE PRECISION NOT NULL, "at" BIGINT NOT NULL, "empty_by" BIGINT NOT NULL, PRIMARY KEY ("key_hash"));

CREATE INDEX "flowbucket_empty_by" ON "flow_buckets" ("empty_by");

CREATE TABLE "flow_flow_nodes" ("flow" VARCHAR(191) NOT NULL, "node" VARCHAR(191) NOT NULL, "seen" BIGINT NOT NULL, "served" TEXT NOT NULL, PRIMARY KEY ("flow", "node"));

CREATE TABLE "flow_flows" ("name" VARCHAR(191) NOT NULL, "mode" VARCHAR(16) NOT NULL, "current_v" BIGINT NOT NULL, "ramp" BIGINT NOT NULL, "ramp_pct" BIGINT NOT NULL, "rev" BIGINT NOT NULL, "live_within" BIGINT NOT NULL, "defaults" TEXT NOT NULL, "vlog" TEXT NOT NULL, PRIMARY KEY ("name"));

CREATE TABLE "flow_gone" ("run" VARCHAR(255) NOT NULL, "ended_at" BIGINT NOT NULL, PRIMARY KEY ("run"));

CREATE TABLE "flow_group_ends" ("parent" VARCHAR(255) NOT NULL, "grp_hash" VARCHAR(64) NOT NULL, "idx" BIGINT NOT NULL, "src" TEXT NOT NULL, "data" BYTEA NOT NULL, PRIMARY KEY ("parent", "grp_hash", "idx"));

CREATE TABLE "flow_group_parts" ("parent" VARCHAR(255) NOT NULL, "grp_hash" VARCHAR(64) NOT NULL, "part" BIGINT NOT NULL, "size" BIGINT NOT NULL, "ended" BIGINT NOT NULL, PRIMARY KEY ("parent", "grp_hash", "part"));

CREATE TABLE "flow_groups" ("parent" VARCHAR(255) NOT NULL, "grp_hash" VARCHAR(64) NOT NULL, "grp" TEXT NOT NULL, "size" BIGINT NOT NULL, "parts" BIGINT NOT NULL, "filled" BIGINT NOT NULL, "closed" BIGINT NOT NULL, PRIMARY KEY ("parent", "grp_hash"));

CREATE TABLE "flow_limits" ("key_hash" VARCHAR(64) NOT NULL, "lkey" TEXT NOT NULL, "max_runs" BIGINT NOT NULL, "no_limit" BIGINT NOT NULL, "by_code" BIGINT NOT NULL, "held" BIGINT NOT NULL, "rewake" BIGINT NOT NULL, PRIMARY KEY ("key_hash"));

CREATE INDEX "flowlimit_rewake" ON "flow_limits" ("rewake");

CREATE TABLE "flow_meta" ("id" BIGINT NOT NULL, "n" BIGINT NOT NULL, PRIMARY KEY ("id"));

CREATE TABLE "flow_pauses" ("queue" VARCHAR(191) NOT NULL, "flow" VARCHAR(191) NOT NULL, "at" BIGINT NOT NULL, PRIMARY KEY ("queue", "flow"));

CREATE TABLE "flow_records" ("run" VARCHAR(255) NOT NULL, "rev" BIGINT NOT NULL, "data" BYTEA NOT NULL, PRIMARY KEY ("run", "rev"));

CREATE TABLE "flow_run_labels" ("run" VARCHAR(255) NOT NULL, "name" TEXT NOT NULL, "value" TEXT NOT NULL, PRIMARY KEY ("run", "name"));

CREATE INDEX "flowrunlabel_name_value_run" ON "flow_run_labels" ("name", "value", "run");

CREATE TABLE "flow_run_limits" ("run" VARCHAR(255) NOT NULL, "key_hash" VARCHAR(64) NOT NULL, "lkey" TEXT NOT NULL, "max_runs" BIGINT NOT NULL, "release_waiting" BIGINT NOT NULL, "held" BIGINT NOT NULL, "live" BIGINT NOT NULL, PRIMARY KEY ("run", "key_hash"));

CREATE INDEX "flowrunlimit_key_hash_live_held" ON "flow_run_limits" ("key_hash", "live", "held");

CREATE TABLE "flow_runs" ("id" VARCHAR(255) NOT NULL, "flow" VARCHAR(191) NOT NULL, "run_key" TEXT NOT NULL, "key_hash" VARCHAR(64), "key_ref" VARCHAR(64), "keep_key" BIGINT NOT NULL, "library" BIGINT NOT NULL, "status" VARCHAR(16) NOT NULL, "pin" BIGINT NOT NULL, "queue" VARCHAR(191) NOT NULL, "rank" BIGINT NOT NULL, "paused" BIGINT NOT NULL, "prune_wait" BIGINT, "old_gen" BIGINT, "let_go" BIGINT, "made_by" VARCHAR(255), "key_until" BIGINT, "blocked" VARCHAR(64), "woken" VARCHAR(64), "part" VARCHAR(64) NOT NULL, "calls" BIGINT NOT NULL, "recheck_at" BIGINT, "timeout_from" BIGINT NOT NULL, "outside" BIGINT NOT NULL, "needs" TEXT NOT NULL, "wake_at" BIGINT, "claim_at" BIGINT, "due_at" BIGINT, "lease_until" BIGINT NOT NULL, "token" BIGINT NOT NULL, "holder" VARCHAR(191), "holds" BIGINT NOT NULL, "named" BIGINT NOT NULL, "cancel_asked" BIGINT NOT NULL, "dead_at" BIGINT, "parent" VARCHAR(255), "undo_of" VARCHAR(255), "source" TEXT NOT NULL, "tick" BIGINT NOT NULL, "created_at" BIGINT NOT NULL, "ended_at" BIGINT NOT NULL, "pruned" BIGINT NOT NULL, "state" BYTEA NOT NULL, PRIMARY KEY ("id"), CONSTRAINT "flow_runs_key_hash_key" UNIQUE ("key_hash"));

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

CREATE TABLE "flow_schedules" ("flow" VARCHAR(191) NOT NULL, "name" VARCHAR(191) NOT NULL, "def" TEXT NOT NULL, "hash" TEXT NOT NULL, "revision" BIGINT NOT NULL, "next_at" BIGINT NOT NULL, "paused" BIGINT NOT NULL, "last_tick" BIGINT NOT NULL, "last_run" VARCHAR(255), "writes" BIGINT NOT NULL, PRIMARY KEY ("flow", "name"));

CREATE INDEX "flowschedule_next_at" ON "flow_schedules" ("next_at");
