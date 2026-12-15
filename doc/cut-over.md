# Cut-over step

The cut-over is the final major step of the migration: it's the moment where your original table is pushed aside, and the ghost table (the one we secretly altered and operated on throughout the process) takes its place.

MySQL poses some limitations on how the table swap can take place. While it supports an atomic swap, it does not allow a connection to swap tables it holds under lock.

The [facebook OSC](https://www.facebook.com/notes/mysql-at-facebook/online-schema-change-for-mysql/430801045932/) tool documents this nicely. Look for **"Cut-over phase"**. The Facebook solution uses a non-atomic swap: the original table is first renamed and pushed aside, then the ghost table is renamed to take its place. In between the two renames there's a brief period of time where your table just does not exist, and queries will fail.

`gh-ost` solves this by using an atomic, two-step blocking swap: while one connection holds the lock, another attempts the atomic `RENAME`. The `RENAME` is guaranteed to not be executed prematurely by positioning a sentry table which blocks the `RENAME` operation until `gh-ost` is satisfied all is in order.

This solution either:
- executes successfully, in which case the tables are swapped atomically and pending connections are blocked for a brief period of time, proceeding to operate on the newly migrated table
- or fails, due to timeout or death of some connection, in which case we are naturally returning to pre-cut-over phase, where the original table is still in place and accessible. This releases the pending connections, which are able again to write to the table, and `gh-ost` is then able to make another attempt at the cut-over.

Also note:
- With `--migrate-on-replica` the cut-over is executed in exactly the same way as on master.
- With `--test-on-replica` the replication is first stopped; then the cut-over is executed just as on master, but then reverted (tables rename forth then back again).

Internals of the atomic cut-over are discussed in [Issue #82](https://github.com/github/gh-ost/issues/82).

At this time the command-line argument `--cut-over` is supported, and defaults to the atomic cut-over algorithm described above. Also supported is `--cut-over=two-step`, which uses the FB non-atomic algorithm, and `--cut-over=trigger`, described below. We recommend using the default cut-over that has been battle tested in our production environments.

## Trigger cut-over (Galera / Percona XtraDB Cluster)

Galera does not replicate `LOCK TABLES`, so the atomic and two-step cut-overs cannot stop writes made on other cluster nodes. `--cut-over=trigger` avoids table locks and uses temporary triggers only during the cut-over:

1. `gh-ost` writes a `StopWriteEvents` hint to the changelog table. Once it reads that hint back from the binary log, it stops applying binlog events to the ghost table and instead records the unique key of every row they touch.
2. `gh-ost` creates `AFTER INSERT`, `AFTER UPDATE` and `AFTER DELETE` triggers on the original table that mirror every write into the ghost table. On Galera these DDL statements run on all nodes (TOI).
3. `gh-ost` writes an `AllEventsUpToTriggersProcessed` hint. Every write after it is handled by the triggers.
4. The rows recorded between the two hints are deleted from the ghost table and copied again from the original table.
5. Both tables are swapped with a single `RENAME TABLE`, and the triggers are dropped.

If an attempt fails, the triggers are dropped before binlog apply resumes, and the recorded keys are kept, so the next attempt copies those rows again. If `gh-ost` aborts, it still drops the triggers during teardown. A run that is killed (for example `kill -9`) can leave triggers named `ghost_<database>_<table>_{ins,upd,del}` on the original table; drop them before dropping the `_gho` table, or writes to the original table will fail.

Notes:
- `--cut-over=trigger` cannot be combined with `--test-on-replica`, `--migrate-on-replica`, `--revert`, `--resume`, `--checkpoint` or `--include-triggers`.
- `--cut-over-lock-timeout-seconds` bounds the wait for each hint, and the metadata-lock wait of the trigger and `RENAME` statements.
- Writes that conflict with the trigger DDL or the `RENAME` may fail with a deadlock / certification error (1213) and must be retried by the application, as with any online schema change tool on Galera.
- The migration lock (`GET_LOCK`) is node-local on Galera. With `pxc_strict_mode=ENFORCING`, PXC rejects `GET_LOCK`; in trigger mode `gh-ost` then continues without the lock and relies on its existing-table checks.
