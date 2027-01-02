CREATE TABLE job(
  id INTEGER PRIMARY KEY CHECK(id=1),
  cron TEXT NOT NULL,       -- empty for a one-time job
  time_zone TEXT NOT NULL,
  payload BLOB,             -- JSON for the receiver, NULL when there is none
  run INTEGER NOT NULL,     -- number of the next run, never used twice
  due_ms INTEGER            -- NULL when no run is planned
) STRICT;

CREATE TABLE runs(
  run INTEGER PRIMARY KEY,
  due_ms INTEGER NOT NULL,
  finished_ms INTEGER NOT NULL,
  attempts INTEGER NOT NULL,
  error TEXT NOT NULL       -- empty when the run succeeded
) STRICT;
