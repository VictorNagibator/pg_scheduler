-- ============================================================
-- scheduler-upgrade: installing 1.0 and updating to 1.1
-- ============================================================
\set VERBOSITY terse

SELECT extversion, extrelocatable FROM pg_extension WHERE extname = 'scheduler';

DROP EXTENSION scheduler;
CREATE EXTENSION scheduler VERSION '1.0';
SELECT extversion FROM pg_extension WHERE extname = 'scheduler';

-- A job created under 1.0 survives the update
SELECT scheduler.add_or_update_job('upg_once', 'sql', 'SELECT 1', NULL, '2000-01-01 00:00:00+00', 3);

ALTER EXTENSION scheduler UPDATE TO '1.1';
SELECT extversion FROM pg_extension WHERE extname = 'scheduler';

-- 1.1 behaviour: a one-time job is disabled after it succeeds
SELECT scheduler.execute_job((SELECT job_id FROM scheduler.jobs WHERE job_name = 'upg_once'));
SELECT enabled, next_run IS NULL AS next_run_null
  FROM scheduler.jobs WHERE job_name = 'upg_once';

-- New indexes exist and functions are no longer executable by PUBLIC
SELECT indexname FROM pg_indexes WHERE schemaname = 'scheduler' AND indexname LIKE '%_idx' ORDER BY 1;
SELECT has_function_privilege('public', 'scheduler.execute_shell_command(text)', 'EXECUTE') AS public_can_run_shell;

SELECT scheduler.delete_job('upg_once');

-- A fresh install ends up at the default version
DROP EXTENSION scheduler;
CREATE EXTENSION scheduler;
SELECT extversion FROM pg_extension WHERE extname = 'scheduler';
