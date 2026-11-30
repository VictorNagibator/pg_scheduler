/*-------------------------------------------------------------------------
 *
 * scheduler.c
 *		Background worker that dispatches jobs defined in scheduler.jobs.
 *
 * The worker connects to the database named by scheduler.database through
 * the regular backend machinery (SPI), so it needs no network access, no
 * password and no pg_hba.conf entry.  Every wake_interval it collects the
 * jobs that are due and runs each one in its own transaction by calling
 * scheduler.execute_job(), which does the actual work and bookkeeping.
 *
 * Copyright (c) 2025-2026, Viktor Donskoi
 *
 * IDENTIFICATION
 *		scheduler.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
/*
 * pgstat.h provides PG_WAIT_EXTENSION (via utils/wait_event.h) and
 * pgstat_report_activity() on every supported branch.
 */
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"

#if PG_VERSION_NUM < 140000
#error "pg_scheduler requires PostgreSQL 14 or newer"
#endif

PG_MODULE_MAGIC;

#define DEFAULT_WAKE_INTERVAL	"10s"
#define DEFAULT_DATABASE		"postgres"
#define USECS_PER_SECOND		INT64CONST(1000000)

/* GUC variables */
static char *scheduler_wake_interval = NULL;
static char *scheduler_database = NULL;

/* Parsed value of scheduler.wake_interval, kept in sync by the assign hook */
static int64 scheduler_sleep_us = 10 * USECS_PER_SECOND;

/* Supported suffixes of scheduler.wake_interval */
typedef struct IntervalUnit
{
	const char *suffix;
	int64		seconds;
} IntervalUnit;

static const IntervalUnit interval_units[] = {
	{"", 1},					/* no suffix means seconds */
	{"s", 1},
	{"min", 60},
	{"h", 60 * 60},
	{"d", 24 * 60 * 60},
	{"w", 7 * 24 * 60 * 60},
	{"mon", 30 * 24 * 60 * 60},
};

void		_PG_init(void);
PGDLLEXPORT void scheduler_main(Datum main_arg);

static bool parse_wake_interval(const char *value, int64 *result_us);
static bool check_wake_interval(char **newval, void **extra, GucSource source);
static void assign_wake_interval(const char *newval, void *extra);
static void fetch_due_jobs(MemoryContext cxt, int32 **job_ids, int *njobs);
static void fetch_due_jobs_internal(MemoryContext cxt, int32 **job_ids, int *njobs);
static void run_job(int32 job_id);

/*
 * Parse a wake interval such as '10s', '5min', '1h', '2d', '1w' or '1mon'
 * into microseconds.  Returns false if the value is malformed, negative or
 * too large to be represented.
 */
static bool
parse_wake_interval(const char *value, int64 *result_us)
{
	char	   *endptr;
	long long	amount;
	int			i;

	if (value == NULL)
		return false;

	errno = 0;
	amount = strtoll(value, &endptr, 10);
	if (errno == ERANGE || endptr == value || amount < 0)
		return false;

	for (i = 0; i < lengthof(interval_units); i++)
	{
		int64		unit_us = interval_units[i].seconds * USECS_PER_SECOND;

		if (strcmp(endptr, interval_units[i].suffix) != 0)
			continue;

		if (amount > PG_INT64_MAX / unit_us)
			return false;

		*result_us = (int64) amount * unit_us;
		return true;
	}

	return false;
}

static bool
check_wake_interval(char **newval, void **extra, GucSource source)
{
	int64		us;

	if (!parse_wake_interval(*newval, &us))
	{
		GUC_check_errdetail("Invalid interval format \"%s\": expected a non-negative "
							"integer followed by one of s, min, h, d, w, mon.",
							*newval);
		return false;
	}
	return true;
}

static void
assign_wake_interval(const char *newval, void *extra)
{
	int64		us;

	/* The check hook already validated the value. */
	if (parse_wake_interval(newval, &us))
		scheduler_sleep_us = us;
}

/*
 * _PG_init
 *		Register the GUCs and the background worker.
 */
void
_PG_init(void)
{
	BackgroundWorker worker;

	DefineCustomStringVariable("scheduler.wake_interval",
							   "Interval between job checks.",
							   "Examples: '10s', '5min', '1h', '2d', '1w', '1mon'.",
							   &scheduler_wake_interval,
							   DEFAULT_WAKE_INTERVAL,
							   PGC_SIGHUP,
							   0,
							   check_wake_interval,
							   assign_wake_interval,
							   NULL);

	DefineCustomStringVariable("scheduler.database",
							   "Database containing the scheduler extension.",
							   "Changing it makes the worker restart and reconnect.",
							   &scheduler_database,
							   DEFAULT_DATABASE,
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

#if PG_VERSION_NUM >= 150000
	MarkGUCPrefixReserved("scheduler");
#else
	EmitWarningsOnPlaceholders("scheduler");
#endif

	/* The worker can only be registered while the postmaster starts up. */
	if (!process_shared_preload_libraries_in_progress)
		return;

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 10;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "scheduler");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "scheduler_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_scheduler");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_scheduler");
	worker.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&worker);
}

/*
 * fetch_due_jobs
 *		Collect the ids of the jobs that are due now.
 *
 * The ids are copied into 'cxt' so that they survive the transaction.
 * On error the error is reported and no jobs are returned.
 */
static void
fetch_due_jobs(MemoryContext cxt, int32 **job_ids, int *njobs)
{
	MemoryContext oldcxt = CurrentMemoryContext;

	*job_ids = NULL;
	*njobs = 0;

	PG_TRY();
	{
		fetch_due_jobs_internal(cxt, job_ids, njobs);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
		*job_ids = NULL;
		*njobs = 0;
	}
	PG_END_TRY();

	MemoryContextSwitchTo(oldcxt);
	pgstat_report_activity(STATE_IDLE, NULL);
}

static void
fetch_due_jobs_internal(MemoryContext cxt, int32 **job_ids, int *njobs)
{
	static bool warned_missing = false;
	int			ret;
	uint64		i;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "pg_scheduler: looking for due jobs");

	ret = SPI_execute("SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'scheduler'",
					  true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "pg_scheduler: could not check for the extension: %s",
			 SPI_result_code_string(ret));
	if (SPI_processed == 0)
	{
		/* Warn once, not on every wakeup. */
		if (!warned_missing)
			ereport(WARNING,
					(errmsg("pg_scheduler: extension \"scheduler\" is not installed in database \"%s\"",
							scheduler_database),
					 errhint("Run CREATE EXTENSION scheduler in that database, or change scheduler.database.")));
		warned_missing = true;
	}
	else
	{
		warned_missing = false;

		ret = SPI_execute("SELECT job_id FROM scheduler.jobs "
						  "WHERE enabled AND next_run <= now() "
						  "ORDER BY next_run",
						  true, 0);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "pg_scheduler: could not fetch due jobs: %s",
				 SPI_result_code_string(ret));

		if (SPI_processed > 0)
		{
			*job_ids = MemoryContextAlloc(cxt, sizeof(int32) * SPI_processed);
			for (i = 0; i < SPI_processed; i++)
			{
				bool		isnull;
				Datum		d = SPI_getbinval(SPI_tuptable->vals[i],
											  SPI_tuptable->tupdesc, 1, &isnull);

				if (!isnull)
					(*job_ids)[(*njobs)++] = DatumGetInt32(d);
			}
		}
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
}

/*
 * run_job
 *		Execute one job in its own transaction.
 *
 * The row is re-checked and locked with SKIP LOCKED, so a job that was
 * disabled, rescheduled or is being run manually in the meantime is left
 * alone.  Errors are reported and rolled back without stopping the worker.
 */
static void
run_job(int32 job_id)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	Oid			argtypes[1] = {INT4OID};
	Datum		args[1] = {Int32GetDatum(job_id)};

	PG_TRY();
	{
		int			ret;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_scheduler: running job");

		ret = SPI_execute_with_args("SELECT 1 FROM scheduler.jobs "
									"WHERE job_id = $1 AND enabled AND next_run <= now() "
									"FOR UPDATE SKIP LOCKED",
									1, argtypes, args, NULL, false, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "pg_scheduler: could not lock job %d: %s",
				 job_id, SPI_result_code_string(ret));

		if (SPI_processed > 0)
		{
			elog(DEBUG1, "pg_scheduler: executing job %d", job_id);
			ret = SPI_execute_with_args("SELECT scheduler.execute_job($1)",
										1, argtypes, args, NULL, false, 0);
			if (ret != SPI_OK_SELECT)
				elog(ERROR, "pg_scheduler: could not execute job %d: %s",
					 job_id, SPI_result_code_string(ret));
		}

		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		/* Report the error, roll back and carry on with the next job. */
		MemoryContextSwitchTo(oldcxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
	}
	PG_END_TRY();

	MemoryContextSwitchTo(oldcxt);
	pgstat_report_activity(STATE_IDLE, NULL);
}

/*
 * scheduler_main
 *		Entry point of the background worker.
 */
void
scheduler_main(Datum main_arg)
{
	MemoryContext cycle_cxt;
	char	   *database;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	/*
	 * Remember which database we are connected to: a bgworker cannot switch
	 * databases, so a change of scheduler.database restarts the worker.
	 */
	database = MemoryContextStrdup(TopMemoryContext, scheduler_database);
	BackgroundWorkerInitializeConnection(database, NULL, 0);

	cycle_cxt = AllocSetContextCreate(TopMemoryContext,
									  "pg_scheduler cycle",
									  ALLOCSET_DEFAULT_SIZES);

	ereport(LOG,
			(errmsg("pg_scheduler started (database \"%s\", wake interval %s)",
					database, scheduler_wake_interval)));

	for (;;)
	{
		int32	   *job_ids;
		int			njobs;
		int			i;
		long		timeout_ms;

		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			int64		old_sleep_us = scheduler_sleep_us;

			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);

			if (strcmp(database, scheduler_database) != 0)
			{
				ereport(LOG,
						(errmsg("pg_scheduler: scheduler.database changed from \"%s\" to \"%s\", restarting",
								database, scheduler_database)));
				/* Exit code 1 makes the postmaster restart us. */
				proc_exit(1);
			}

			if (old_sleep_us != scheduler_sleep_us)
				ereport(LOG,
						(errmsg("pg_scheduler: wake interval changed to %s",
								scheduler_wake_interval)));
		}

		MemoryContextReset(cycle_cxt);
		fetch_due_jobs(cycle_cxt, &job_ids, &njobs);

		if (njobs > 0)
			elog(DEBUG1, "pg_scheduler: found %d due job(s)", njobs);

		for (i = 0; i < njobs; i++)
		{
			CHECK_FOR_INTERRUPTS();
			run_job(job_ids[i]);
		}

		pgstat_report_stat(true);

		/* Sleep at least 10ms and at most what WaitLatch() can take. */
		timeout_ms = (long) Min(scheduler_sleep_us / 1000, (int64) INT_MAX);
		if (timeout_ms < 10)
			timeout_ms = 10;

		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 timeout_ms,
						 PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}
