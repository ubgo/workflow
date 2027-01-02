-- ubgo/workflow/sqlstore/outbox/v3 on sqlite, generation 1

CREATE TABLE "flow_outboxes" ("seq" INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, "id" TEXT NOT NULL, "flow" TEXT NOT NULL, "version" INTEGER NOT NULL, "input" BLOB NOT NULL, "run_key" TEXT, "keep_key" INTEGER NOT NULL, "run_at" INTEGER NOT NULL, "queue" TEXT NOT NULL, "priority" INTEGER NOT NULL, "labels" TEXT NOT NULL, "status" TEXT NOT NULL, "attempts" INTEGER NOT NULL, "due" INTEGER NOT NULL, "lease_token" TEXT, "lease_until" INTEGER NOT NULL, "created_at" INTEGER NOT NULL, "last_err" TEXT);

CREATE UNIQUE INDEX "flow_outboxes_id_key" ON "flow_outboxes" ("id");

CREATE INDEX "flowoutbox_status_flow_due_seq" ON "flow_outboxes" ("status", "flow", "due", "seq");

CREATE INDEX "flowoutbox_lease_token" ON "flow_outboxes" ("lease_token");
