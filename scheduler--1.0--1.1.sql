/* scheduler--1.0--1.1.sql */

-- Complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION scheduler UPDATE TO '1.1'" to load this file. \quit

/*-------------------------------------------------------------------------
 * SET_NEXT_RUN() - Calculate next execution time
 *
 * Only (re)computes next_run when a job is inserted or when its schedule
 * (schedule_interval, schedule_time) or its enabled flag changes.  Any other
 * update keeps the next_run given by the statement, which lets
 * execute_job() advance the schedule itself.
 *
 * Rules:
 *   - disabled job                      -> NULL
 *   - recurring, start time in future   -> schedule_time
 *   - recurring, otherwise              -> now() + schedule_interval
 *   - one-time                          -> schedule_time, or now() if unset
 *-------------------------------------------------------------------------
 */
CREATE OR REPLACE FUNCTION scheduler.set_next_run() RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND NEW.enabled = OLD.enabled
       AND NEW.schedule_interval IS NOT DISTINCT FROM OLD.schedule_interval
       AND NEW.schedule_time IS NOT DISTINCT FROM OLD.schedule_time THEN
        RETURN NEW;
    END IF;

    IF NOT NEW.enabled THEN
        NEW.next_run := NULL;
    ELSIF NEW.schedule_interval IS NOT NULL THEN
        NEW.next_run := CASE
            WHEN NEW.schedule_time > now() THEN NEW.schedule_time
            ELSE now() + NEW.schedule_interval
        END;
    ELSE
        NEW.next_run := COALESCE(NEW.schedule_time, now());
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

/*-------------------------------------------------------------------------
 * EXECUTE_JOB() - Core job execution function
 *
 * Changes from 1.0:
 *   - a recurring job is rescheduled to start_time + schedule_interval
 *     whatever the outcome (failures are retried at the next slot);
 *   - a one-time job is disabled after a successful run instead of being
 *     re-run on every wakeup; a failed one is retried on the next wakeup;
 *   - jobs are still disabled after max_attempts consecutive failures.
 *-------------------------------------------------------------------------
 */
CREATE OR REPLACE FUNCTION scheduler.execute_job(target_job_id INT)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    job_rec        scheduler.jobs%ROWTYPE;
    start_time     TIMESTAMPTZ;
    result_status  BOOLEAN := TRUE;
    result_message TEXT := 'Success';
BEGIN
    SELECT * INTO job_rec
    FROM scheduler.jobs
    WHERE job_id = target_job_id
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Job % not found', target_job_id;
    END IF;

    IF NOT job_rec.enabled THEN
        RAISE NOTICE 'Job "%" (ID: %) is disabled. Skipping execution.',
                     job_rec.job_name, job_rec.job_id;
        RETURN;
    END IF;

    start_time := clock_timestamp();

    BEGIN
        IF job_rec.job_type = 'sql' THEN
            EXECUTE job_rec.command;
        ELSE
            EXECUTE format('COPY (SELECT 1) TO PROGRAM %L', job_rec.command);
        END IF;
    EXCEPTION
        WHEN OTHERS THEN
            result_status := FALSE;
            result_message := SQLERRM;
    END;

    UPDATE scheduler.jobs
    SET last_run         = start_time,
        last_status      = result_status,
        last_message     = result_message,
        current_attempts = CASE WHEN result_status THEN 0 ELSE current_attempts + 1 END,
        enabled = CASE
            WHEN NOT result_status AND current_attempts + 1 >= max_attempts THEN FALSE
            WHEN result_status AND schedule_interval IS NULL THEN FALSE
            ELSE enabled
        END,
        next_run = CASE
            WHEN schedule_interval IS NOT NULL THEN start_time + schedule_interval
            ELSE next_run
        END
    WHERE job_id = job_rec.job_id;

    INSERT INTO scheduler.job_logs(job_id, run_time, status, message, duration)
    VALUES (job_rec.job_id, start_time, result_status, result_message,
            clock_timestamp() - start_time);
END;
$$;

COMMENT ON FUNCTION scheduler.execute_job IS 'Run a job now and record the outcome';

/* The worker looks up due jobs by next_run; logs are deleted by job_id. */
CREATE INDEX jobs_next_run_idx ON scheduler.jobs (next_run) WHERE enabled;
CREATE INDEX job_logs_job_id_idx ON scheduler.job_logs (job_id, run_time);

/*
 * The functions run with the caller's privileges, so the table and
 * COPY PROGRAM permissions already protect them; still, nothing here is
 * meant for unprivileged roles.  Grant EXECUTE explicitly if needed.
 */
REVOKE ALL ON FUNCTION scheduler.add_or_update_job(TEXT, TEXT, TEXT, INTERVAL, TIMESTAMPTZ, INT) FROM PUBLIC;
REVOKE ALL ON FUNCTION scheduler.toggle_job(TEXT, BOOLEAN) FROM PUBLIC;
REVOKE ALL ON FUNCTION scheduler.delete_job(TEXT) FROM PUBLIC;
REVOKE ALL ON FUNCTION scheduler.execute_job(INT) FROM PUBLIC;
REVOKE ALL ON FUNCTION scheduler.execute_shell_command(TEXT) FROM PUBLIC;
