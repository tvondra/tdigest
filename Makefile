# The version the distribution archive and the release notes are built for.
# The extension name is not read from META.json - the name there is the PGXN
# distribution name ("t-digest"), which is not the name of the extension.
DISTVERSION  = $(shell grep -m 1 '[[:space:]]\{3\}"version":' '$(srcdir)/META.json' | \
               sed -e 's/[[:space:]]*"version":[[:space:]]*"\([^"]*\)",\{0,1\}/\1/')

MODULE_big = tdigest
OBJS = tdigest.o

EXTENSION = tdigest
DATA = tdigest--1.0.0.sql tdigest--1.0.0--1.0.1.sql tdigest--1.0.1--1.2.0.sql \
	tdigest--1.2.0--1.3.0.sql tdigest--1.3.0--1.4.0.sql tdigest--1.4.0--1.4.1.sql \
	tdigest--1.4.1--1.4.2.sql tdigest--1.4.2--1.4.3.sql tdigest--1.4.3--1.4.4.sql \
	tdigest--1.4.4--1.4.5.sql tdigest--1.4.5--1.4.6.sql tdigest--1.4.6--1.4.7.sql \
	tdigest--1.4.7--2.0.0-dev.sql

# Both paths have to point to the source tree, to support VPATH builds. A
# relative --inputdir would be looked up in the build directory (and it
# overrides the --inputdir=$(srcdir) passed by PGXS).
REGRESS      = --schedule=$(srcdir)/test/parallel_schedule
REGRESS_OPTS = --inputdir=$(srcdir)/test

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

# Run each psql in a private directory (see test/isolated-psql.sh). Tests that
# run in parallel use the same names for their client-side COPY files, so the
# launcher has to be there even when REGRESS_OPTS is set on the command line,
# which replaces the value assigned above. Hence the override.
#
# The option goes in front of the other ones, so that a --launcher specified
# by the user still takes precedence (pg_regress uses the last one). To keep
# the tests isolated, such a launcher has to start with the script too, e.g.
# --launcher='sh test/isolated-psql.sh valgrind'.
override REGRESS_OPTS := --launcher='sh $(srcdir)/test/isolated-psql.sh' $(REGRESS_OPTS)

# Disable FP contraction, if supported, for native code and LLVM bitcode.
# Append after PGXS so this overrides any earlier -ffp-contract option.
FP_CONTRACT := $(shell $(CC) -ffp-contract=off -xc -E /dev/null > /dev/null 2>&1 \
                       && echo -ffp-contract=off)
override CFLAGS += $(FP_CONTRACT)
override BITCODE_CFLAGS += $(FP_CONTRACT)

# The PGXS "uninstall" target only removes the files currently listed in DATA,
# so scripts installed by an older build (e.g. upgrade scripts that were since
# renamed or removed) would be left behind. Match the control file and versioned
# SQL scripts, not just the name prefix, which other extensions may share.
#
# A recipe can't be appended to the PGXS "uninstall" rule, so this is hooked in
# as a prerequisite (which means it runs before the PGXS part - that's fine,
# the two steps are independent).
uninstall: uninstall-stale

.PHONY: uninstall-stale
uninstall-stale:
	rm -f '$(DESTDIR)$(datadir)/extension/$(EXTENSION).control' \
		'$(DESTDIR)$(datadir)/extension/$(EXTENSION)--'*.sql

.PHONY: dist
dist:
	git -C '$(srcdir)' archive --format zip --prefix=$(EXTENSION)-$(DISTVERSION)/ \
		-o '$(CURDIR)/$(EXTENSION)-$(DISTVERSION).zip' HEAD

# The output is tracked, so checkout timestamps do not establish whether its
# contents match the release selected by META.json.
.PHONY: latest-changes.md
latest-changes.md: $(srcdir)/Changes $(srcdir)/META.json
	perl -e 'while (<>) {last if /^(v?\Q${DISTVERSION}\E)/; } print "Changes for v${DISTVERSION}:\n"; while (<>) { last if /^\s*$$/; s/^\s+//; print }' '$<' > $@
