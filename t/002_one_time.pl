# ============================================================
# 002_one_time.pl - one-time jobs run exactly once
#
# Regression test for 1.0, where a one-time job kept next_run in the past
# after a successful run and was re-executed on every worker wakeup.
# ============================================================
use strict;
use warnings;

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('once');
$node->init;
$node->append_conf('postgresql.conf', "shared_preload_libraries = 'scheduler'");
$node->append_conf('postgresql.conf', "scheduler.wake_interval = '1s'");
$node->start;

$node->safe_psql(
	'postgres', q{
	CREATE EXTENSION scheduler;
	CREATE TABLE public.hits(x int);
	SELECT scheduler.add_or_update_job(
		'once', 'sql', 'INSERT INTO public.hits VALUES (1)', NULL, now(), 3);
});

ok( $node->poll_query_until(
		'postgres', "SELECT NOT enabled FROM scheduler.jobs WHERE job_name = 'once'"),
	'one-time job is disabled after it ran');

# Give the worker a few more wakeups to (wrongly) run it again.
sleep 3;

is($node->safe_psql('postgres', 'SELECT count(*) FROM public.hits'),
	'1', 'one-time job ran exactly once');
is( $node->safe_psql(
		'postgres',
		"SELECT last_status, next_run IS NULL FROM scheduler.jobs WHERE job_name = 'once'"),
	't|t',
	'one-time job succeeded and has no next run');

done_testing();
