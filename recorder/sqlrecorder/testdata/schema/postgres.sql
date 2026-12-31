-- sqlrecorder on postgres, generation 1

CREATE TABLE IF NOT EXISTS recorder_runs (
  id TEXT NOT NULL PRIMARY KEY,
  flow TEXT NOT NULL,
  rkey TEXT NOT NULL,
  version BIGINT NOT NULL,
  instance TEXT NOT NULL,
  generation BIGINT NOT NULL,
  attempt BIGINT NOT NULL,
  labels TEXT,
  source TEXT NOT NULL,
  status TEXT NOT NULL,
  err_msg TEXT,
  err_code TEXT,
  output BYTEA,
  output_size BIGINT NOT NULL,
  output_codec TEXT NOT NULL,
  input BYTEA,
  input_size BIGINT NOT NULL,
  input_codec TEXT NOT NULL,
  created BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  copied BIGINT NOT NULL,
  synced TEXT NOT NULL,
  trimmed BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS recorder_calls (
  run_id TEXT NOT NULL,
  instance TEXT NOT NULL,
  attempt BIGINT NOT NULL,
  ckey TEXT NOT NULL,
  cid TEXT NOT NULL,
  kind TEXT NOT NULL,
  action TEXT NOT NULL,
  status TEXT NOT NULL,
  child TEXT NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output BYTEA,
  output_size BIGINT NOT NULL,
  output_codec TEXT NOT NULL,
  err_msg TEXT,
  err_code TEXT,
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, instance, attempt, ckey)
);

CREATE TABLE IF NOT EXISTS recorder_labels (
  run_id TEXT NOT NULL,
  kh TEXT NOT NULL,
  vh TEXT NOT NULL,
  k TEXT NOT NULL,
  v TEXT NOT NULL,
  PRIMARY KEY (run_id, kh)
);

CREATE TABLE IF NOT EXISTS recorder_archive (
  id TEXT NOT NULL PRIMARY KEY,
  flow TEXT NOT NULL,
  ended BIGINT NOT NULL,
  body BYTEA NOT NULL,
  output BYTEA,
  input BYTEA,
  copies BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS recorder_archive_calls (
  run_id TEXT NOT NULL,
  copy BIGINT NOT NULL,
  instance TEXT NOT NULL,
  attempt BIGINT NOT NULL,
  ckey TEXT NOT NULL,
  cid TEXT NOT NULL,
  kind TEXT NOT NULL,
  action TEXT NOT NULL,
  status TEXT NOT NULL,
  child TEXT NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output BYTEA,
  output_size BIGINT NOT NULL,
  output_codec TEXT NOT NULL,
  err_msg TEXT,
  err_code TEXT,
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, copy, instance, attempt, ckey)
);

CREATE TABLE IF NOT EXISTS recorder_archive_left (
  run_id TEXT NOT NULL PRIMARY KEY
);

CREATE INDEX IF NOT EXISTS recorder_runs_created ON recorder_runs (created, id);

CREATE INDEX IF NOT EXISTS recorder_runs_ended ON recorder_runs (status, ended);

CREATE INDEX IF NOT EXISTS recorder_runs_flow ON recorder_runs (flow, created);

CREATE INDEX IF NOT EXISTS recorder_labels_kv ON recorder_labels (kh, vh);

CREATE INDEX IF NOT EXISTS recorder_archive_ended ON recorder_archive (ended);
