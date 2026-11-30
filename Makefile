# pg_scheduler - job scheduler extension for PostgreSQL

EXTENSION = scheduler
MODULE_big = scheduler
OBJS = scheduler.o
DATA = scheduler--1.0.sql scheduler--1.0--1.1.sql
PGFILEDESC = "pg_scheduler - SQL/shell job scheduler"

REGRESS = scheduler-test scheduler-api scheduler-schedule scheduler-execute scheduler-upgrade
REGRESS_OPTS = --load-extension=scheduler

# End-to-end tests of the background worker (t/*.pl)
TAP_TESTS = 1

ifdef USE_PGXS
PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_scheduler
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
