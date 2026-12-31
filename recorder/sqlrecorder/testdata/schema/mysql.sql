-- sqlrecorder on mysql, generation 1

CREATE TABLE IF NOT EXISTS recorder_runs (
  id VARBINARY(512) NOT NULL PRIMARY KEY,
  flow VARBINARY(512) NOT NULL,
  rkey LONGTEXT NOT NULL,
  version BIGINT NOT NULL,
  instance VARBINARY(512) NOT NULL,
  generation BIGINT NOT NULL,
  attempt BIGINT NOT NULL,
  labels LONGTEXT,
  source VARBINARY(512) NOT NULL,
  status VARBINARY(512) NOT NULL,
  err_msg LONGTEXT,
  err_code LONGTEXT,
  output LONGBLOB,
  output_size BIGINT NOT NULL,
  output_codec LONGTEXT NOT NULL,
  input LONGBLOB,
  input_size BIGINT NOT NULL,
  input_codec LONGTEXT NOT NULL,
  created BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  copied BIGINT NOT NULL,
  synced LONGTEXT NOT NULL,
  trimmed BIGINT NOT NULL,
  INDEX recorder_runs_created (created, id),
  INDEX recorder_runs_ended (status, ended),
  INDEX recorder_runs_flow (flow, created)
) DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS recorder_calls (
  run_id VARBINARY(512) NOT NULL,
  instance VARBINARY(512) NOT NULL,
  attempt BIGINT NOT NULL,
  ckey VARBINARY(512) NOT NULL,
  cid LONGTEXT NOT NULL,
  kind VARBINARY(512) NOT NULL,
  action LONGTEXT NOT NULL,
  status VARBINARY(512) NOT NULL,
  child LONGTEXT NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output LONGBLOB,
  output_size BIGINT NOT NULL,
  output_codec LONGTEXT NOT NULL,
  err_msg LONGTEXT,
  err_code LONGTEXT,
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, instance, attempt, ckey)
) DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS recorder_labels (
  run_id VARBINARY(512) NOT NULL,
  kh VARBINARY(512) NOT NULL,
  vh VARBINARY(512) NOT NULL,
  k LONGTEXT NOT NULL,
  v LONGTEXT NOT NULL,
  PRIMARY KEY (run_id, kh),
  INDEX recorder_labels_kv (kh, vh)
) DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS recorder_archive (
  id VARBINARY(512) NOT NULL PRIMARY KEY,
  flow VARBINARY(512) NOT NULL,
  ended BIGINT NOT NULL,
  body LONGBLOB NOT NULL,
  output LONGBLOB,
  input LONGBLOB,
  copies BIGINT NOT NULL DEFAULT 0,
  INDEX recorder_archive_ended (ended)
) DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS recorder_archive_calls (
  run_id VARBINARY(512) NOT NULL,
  copy BIGINT NOT NULL,
  instance VARBINARY(512) NOT NULL,
  attempt BIGINT NOT NULL,
  ckey VARBINARY(512) NOT NULL,
  cid LONGTEXT NOT NULL,
  kind VARBINARY(512) NOT NULL,
  action LONGTEXT NOT NULL,
  status VARBINARY(512) NOT NULL,
  child LONGTEXT NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output LONGBLOB,
  output_size BIGINT NOT NULL,
  output_codec LONGTEXT NOT NULL,
  err_msg LONGTEXT,
  err_code LONGTEXT,
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, copy, instance, attempt, ckey)
) DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS recorder_archive_left (
  run_id VARBINARY(512) NOT NULL PRIMARY KEY
) DEFAULT CHARACTER SET utf8mb4;
