-- ubgo/workflow/sqlstore/outbox/v3 on postgres, generation 1

CREATE TABLE "flow_outboxes" ("seq" bigserial NOT NULL, "id" VARCHAR(64) NOT NULL, "flow" VARCHAR(191) NOT NULL, "version" BIGINT NOT NULL, "input" BYTEA NOT NULL, "run_key" VARCHAR(255), "keep_key" BIGINT NOT NULL, "run_at" BIGINT NOT NULL, "queue" VARCHAR(191) NOT NULL, "priority" BIGINT NOT NULL, "labels" TEXT NOT NULL, "status" VARCHAR(16) NOT NULL, "attempts" BIGINT NOT NULL, "due" BIGINT NOT NULL, "lease_token" VARCHAR(64), "lease_until" BIGINT NOT NULL, "created_at" BIGINT NOT NULL, "last_err" TEXT, PRIMARY KEY ("seq"), CONSTRAINT "flow_outboxes_id_key" UNIQUE ("id"));

CREATE INDEX "flowoutbox_status_flow_due_seq" ON "flow_outboxes" ("status", "flow", "due", "seq");

CREATE INDEX "flowoutbox_lease_token" ON "flow_outboxes" ("lease_token");
