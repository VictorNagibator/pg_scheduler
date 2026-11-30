# Changelog

## 1.1 (2026-11-30)

### Fixed

* One-time jobs ran again on every wakeup after they succeeded. The
  `next_run` trigger recomputed the value on every `UPDATE` and overwrote
  what `execute_job()` had set. A one-time job is now disabled after a
  successful run.
* The background worker could not reach the database unless the server
  listened on the default port and socket directory. It also needed a role
  named like the OS user, and authentication that requires no password. The
  worker now uses an in-server connection (SPI) instead of a libpq connection
  to itself.
* One job raising an error outside its own exception handler aborted the
  batch, together with the work of the jobs that ran before it.
* `make` used the first `pg_config` found in `PATH` for include paths and
  ignored `PG_CONFIG`.
* The control file declared the extension relocatable, but the schema
  name is hard-coded.

### Changed

* Added PostgreSQL 19 support (tested by CI).

* Every job runs in its own transaction.
* A recurring job's `next_run` is its last start time plus the interval.
  Previously, it was the time the run finished plus the interval.
* A one-time job with no start time runs as soon as possible. Previously,
  it never ran.
* Updates that do not touch `schedule_interval`, `schedule_time` or
  `enabled` keep `next_run` as it is.
* An invalid `scheduler.wake_interval` is rejected on reload, and the
  previous value is kept. Previously, the scheduler fell back to 10s.
  Unknown units are now errors instead of being read as seconds.
* Changing `scheduler.database` restarts the worker in the new database.
* The worker shows up as `pg_scheduler` in `pg_stat_activity`.
* `EXECUTE` on the API functions is revoked from `PUBLIC`.
* Added indexes on `jobs(next_run) WHERE enabled` and `job_logs(job_id, run_time)`.
* The extension no longer links against libpq.

## 1.0

First release: SQL and shell jobs, recurring and one-time schedules,
retries, an execution log and a background worker.
