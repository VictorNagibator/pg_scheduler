# pg_scheduler

[![CI](https://github.com/VictorNagibator/pg_scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/VictorNagibator/pg_scheduler/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![pgext.cloud](https://img.shields.io/badge/pgext.cloud-scheduler-336791?logo=postgresql&logoColor=white)](https://pgext.cloud/e/scheduler/)

`pg_scheduler` is a PostgreSQL extension that runs SQL statements and shell
commands on a schedule, from a background worker inside the database server.
No cron, no external daemon: jobs, their state and their execution history
live in ordinary tables.

The extension is listed in the [pgext.cloud](https://pgext.cloud/e/scheduler/)
PostgreSQL extension catalog under the name `scheduler`.

Supported PostgreSQL versions: **14, 15, 16, 17, 18 and 19** (every one is built
and tested by CI).

## Features

* **SQL and shell jobs**: run any SQL statement, or a shell command through
  `COPY ... TO PROGRAM`.
* **Recurring jobs**: run every `interval`, optionally starting at a given time.
* **One-time jobs**: run once at a given time, then switch off.
* **Retries**: a failing job is retried and disabled after `max_attempts`
  consecutive failures.
* **Execution log**: every run is recorded with its start time, duration,
  status and error message.
* **Isolation**: every job runs in its own transaction, so one failing or slow
  job does not affect the others.
* **Live configuration**: the polling interval and the target database can be
  changed with a configuration reload, no restart needed.

## How it works

```
postmaster
  └─ pg_scheduler background worker  (connected to scheduler.database)
       every scheduler.wake_interval:
         1. SELECT the jobs WHERE enabled AND next_run <= now()
         2. for each job, in its own transaction:
              lock the row (FOR UPDATE SKIP LOCKED)
              SELECT scheduler.execute_job(job_id)
                ├─ run the command (errors are caught)
                ├─ update last_run / last_status / next_run / attempts
                └─ INSERT INTO scheduler.job_logs
```

The worker is an in-server backend that runs as the bootstrap superuser. It
does not open a network connection, so it needs no password and no
`pg_hba.conf` entry. It shows up in `pg_stat_activity` with
`backend_type = 'pg_scheduler'`.

## Installation

Requirements: PostgreSQL 14–19 with its server development headers
(`postgresql-server-dev-NN` on Debian/Ubuntu), a C compiler and `make`.

1. **Build and install**

   ```sh
   git clone https://github.com/VictorNagibator/pg_scheduler.git
   cd pg_scheduler
   make USE_PGXS=1
   sudo make USE_PGXS=1 install
   ```

   With several PostgreSQL versions installed, pick one with
   `PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config`.

2. **Load the library at server start** in `postgresql.conf`:

   ```conf
   shared_preload_libraries = 'scheduler'
   ```

3. **Restart PostgreSQL**

   ```sh
   sudo systemctl restart postgresql
   ```

4. **Create the extension** in the database named by `scheduler.database`
   (`postgres` by default):

   ```sql
   CREATE EXTENSION scheduler;
   ```

### Upgrading from 1.0

Install the new version as above, restart the server (to load the new
library), then run:

```sql
ALTER EXTENSION scheduler UPDATE TO '1.1';
```

See [CHANGELOG.md](CHANGELOG.md) for what changed.

## Configuration

Both settings can be changed in `postgresql.conf` and applied with
`SELECT pg_reload_conf();`.

| Setting                   | Default      | Description |
| ------------------------- | ------------ | ----------- |
| `scheduler.wake_interval` | `'10s'`      | How often the worker looks for due jobs. |
| `scheduler.database`      | `'postgres'` | Database where the extension is installed. Changing it restarts the worker, which then reconnects to the new database. |

`scheduler.wake_interval` is a non-negative integer followed by a unit, with
no space: `s` (seconds), `min`, `h`, `d`, `w` (7 days) or `mon` (30 days).
Without a unit, seconds are assumed. An invalid value is rejected with an
error in the server log, and the previous value is kept.

```conf
scheduler.wake_interval = '30s'
scheduler.database = 'analytics'
```

The wake interval sets the resolution of the scheduler: a job is never started
earlier than its `next_run`, but may start up to one wake interval later.

## API

All objects live in the `scheduler` schema. The functions require superuser
privileges by default. Grant `EXECUTE` and table privileges explicitly if other
roles should manage jobs.

| Function | Description |
| -------- | ----------- |
| `add_or_update_job(p_name, p_type, p_cmd, p_interval DEFAULT NULL, p_time DEFAULT NULL, p_max_attempts DEFAULT 3)` | Create a job, or update the job with that name. Updating re-enables the job and resets its failure counter. Returns `'created'` or `'updated'`. |
| `toggle_job(name, enabled)` | Enable or disable a job. |
| `delete_job(name)` | Delete a job together with its log. |
| `execute_job(job_id)` | Run a job right now, as the worker would. |
| `execute_shell_command(command)` | Run a shell command through `COPY ... TO PROGRAM`. |

### Scheduling rules

| `p_interval` | `p_time`    | Behaviour |
| ---------- | ------------- | --------- |
| set        | in the future | First run at `start_time`, then every `interval`. |
| set        | past / `NULL` | First run after one `interval`, then every `interval`. |
| `NULL`     | set           | One run at `start_time`. The job is disabled after it succeeds. |
| `NULL`     | `NULL`        | One run as soon as possible. The job is disabled after it succeeds. |

After each run of a recurring job, `next_run` becomes the start of that run
plus `interval`. A failed run counts towards `max_attempts`. A recurring job
retries at its next slot, a one-time job at the next wakeup. Once a job reaches
`max_attempts` consecutive failures, it is disabled.

### Table `scheduler.jobs`

| Column              | Type          | Description |
| ------------------- | ------------- | ----------- |
| `job_id`            | `SERIAL`      | Unique job identifier |
| `job_name`          | `TEXT`        | Unique human-readable name |
| `job_type`          | `TEXT`        | `'sql'` or `'shell'` |
| `command`           | `TEXT`        | SQL statement or shell command |
| `schedule_interval` | `INTERVAL`    | Recurrence interval (`NULL` for one-time jobs) |
| `schedule_time`     | `TIMESTAMPTZ` | Start time (nullable) |
| `enabled`           | `BOOLEAN`     | Whether the job is active |
| `last_run`          | `TIMESTAMPTZ` | Start of the last run |
| `next_run`          | `TIMESTAMPTZ` | Next scheduled run (`NULL` when disabled) |
| `last_status`       | `BOOLEAN`     | Whether the last run succeeded |
| `last_message`      | `TEXT`        | `'Success'` or the error message of the last run |
| `max_attempts`      | `INT`         | Consecutive failures before the job is disabled |
| `current_attempts`  | `INT`         | Current number of consecutive failures |
| `created_at`        | `TIMESTAMPTZ` | Creation time |
| `updated_at`        | `TIMESTAMPTZ` | Last modification time |

### Table `scheduler.job_logs`

| Column     | Type          | Description |
| ---------- | ------------- | ----------- |
| `log_id`   | `SERIAL`      | Unique log entry identifier |
| `job_id`   | `INT`         | The job (rows are deleted together with the job) |
| `run_time` | `TIMESTAMPTZ` | Start of the run |
| `status`   | `BOOLEAN`     | Whether the run succeeded |
| `message`  | `TEXT`        | `'Success'` or the error message |
| `duration` | `INTERVAL`    | How long the run took |

## Examples

### A recurring SQL job

```sql
SELECT scheduler.add_or_update_job(
    'cleanup_old_records',
    'sql',
    $$DELETE FROM audit_logs WHERE created_at < now() - interval '30 days'$$,
    '1 day',                   -- every day
    '2027-01-01 03:00:00+00',  -- starting at 03:00 UTC
    3                          -- disable after 3 failures in a row
);
```

### A one-time shell job

```sql
SELECT scheduler.add_or_update_job(
    'notify_backup',
    'shell',
    'echo "Backup completed" | mail -s "Backup" admin@example.com',
    NULL,
    '2027-01-10 15:30:00+00'
);
```

### Keeping the log small, using the scheduler itself

```sql
SELECT scheduler.add_or_update_job(
    'purge_job_logs',
    'sql',
    $$DELETE FROM scheduler.job_logs WHERE run_time < now() - interval '14 days'$$,
    '1 day'
);
```

### Managing jobs

```sql
SELECT scheduler.toggle_job('cleanup_old_records', false);  -- pause
SELECT scheduler.toggle_job('cleanup_old_records', true);   -- resume
SELECT scheduler.delete_job('notify_backup');
```

### Inspecting jobs and their history

```sql
SELECT job_name, enabled, next_run, last_status, last_message
FROM scheduler.jobs
ORDER BY next_run;

SELECT l.run_time, l.status, l.duration, l.message
FROM scheduler.job_logs l
JOIN scheduler.jobs j USING (job_id)
WHERE j.job_name = 'cleanup_old_records'
ORDER BY l.run_time DESC
LIMIT 20;
```

## Security notes

* Shell jobs run as the operating system user of the PostgreSQL server, with
  its permissions. Treat the right to create jobs like superuser access.
* SQL jobs run as the bootstrap superuser. Do not build `command` from
  untrusted input.
* Since 1.1, `EXECUTE` on the API functions is revoked from `PUBLIC`.

## Testing

The extension has two test suites:

* **Regression tests** (`sql/*.sql`, `expected/*.out`, run by `pg_regress`):
  * `scheduler-test`: basic add, update, toggle, delete and execution logging.
  * `scheduler-api`: the job definition API and the table constraints.
  * `scheduler-schedule`: how `next_run` is computed and the `updated_at` trigger.
  * `scheduler-execute`: execution, failures, retries, one-time jobs and deleting logs with their job.
  * `scheduler-upgrade`: installing 1.0 and updating it to 1.1.
* **TAP tests** (`t/*.pl`, run by `prove`): they start a real cluster with
  the library preloaded and check that the background worker:
  * runs due SQL and shell jobs;
  * retries failing jobs and then disables them;
  * skips disabled jobs and runs a one-time job exactly once;
  * handles reloads (an invalid interval, a database change).
  TAP tests need PostgreSQL built with `--enable-tap-tests` and the
  `IPC::Run` Perl module.

Run both suites against an installed server:

```sh
make USE_PGXS=1 install
make USE_PGXS=1 installcheck
```

Or let `run_tests.sh` set up a throwaway cluster, build, install, test and
stop it:

```sh
./run_tests.sh                                   # uses pg_config from PATH
PG_CONFIG=/path/to/pg_config SUDO= ./run_tests.sh  # writable install, no sudo
```

## License

[MIT](LICENSE)
