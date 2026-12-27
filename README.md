# postgres-readmodel-kit

A SQL reference implementation for keeping one current reading per weather
station. The only runtime dependency is PostgreSQL. All examples are synthetic.

## Try it

Use an empty disposable database. The install creates a new `rm` schema and
fails if it already exists. Run from the repository root:

```sh
createdb kit_demo
psql -X -1 -v ON_ERROR_STOP=1 -d kit_demo -f kit.sql
psql -X -v ON_ERROR_STOP=1 -d kit_demo <<'SQL'
INSERT INTO rm.sample VALUES (1,'ridge',7,14), (2,'ridge',7,16);
SELECT rm.refresh(100); -- 1 distinct station processed
TABLE rm.latest;        -- ridge, 2, 7, 16
DELETE FROM rm.sample WHERE id = 2;
SELECT rm.rebuild();    -- generation 2
TABLE rm.latest;        -- ridge, 1, 7, 14
SQL
```

## Consistency contract

* `rm.winners` defines identity and ordering once for both paths. Highest tick
  wins, then highest unique sample ID. The trigger queues both sides of a move;
  deleting the final sample removes the projected row on refresh.
* Each worker calls `SELECT rm.refresh(100)` in its own short **READ COMMITTED**
  transaction. Claims use `SKIP LOCKED` in ticket order. Zero means nothing
  claimable right now, not necessarily an empty queue. Poll again with backoff.
  Repeated writes share one ticket. The upsert waits behind an in-flight claim
  and recreates work after commit. Rollback restores both rows and tickets.
* `rm.rebuild()` blocks source writes and takes the generation row exclusively
  while workers hold it in shared mode. It builds a fresh generation, flips the
  pointer and deletes obsolete rows and tickets in one transaction. Readers of
  `rm.latest` see a complete old or new generation per statement, without DDL.
  The return value is the generation, not the row count.

## Adapting it

Replace the sample table, identity, winner ordering and snapshot columns together.
For joins, invalidate every affected key and fence every source in a consistent
order during rebuilds. Do not bypass row triggers with `TRUNCATE` or write to
internal tables. Functions run with caller rights; use trusted roles and grant
readers only schema usage and SELECT on `rm.latest`.

This is eventual consistency, not an event log. Supply your own scheduler,
retry whole transactions after deadlocks, and monitor queue depth and age.
Avoid mixing writes and maintenance in the same transaction. Budget for a second
copy, WAL and vacuum during rebuilds. Rollback is transactional, not a way to
restore a previous generation after commit.

## Optional Python helpers

Copy `postgres_readmodel.py` and `LICENSE` from one pinned revision. The module
uses only the standard library (Python 3.10+); it neither opens a database nor
installs the example schema on import.

* `read_sql(Path("migrations"))` reads UTF-8 `.sql` files in filename order,
  separated by blank lines. An empty directory fails. `legacy=True` falls back
  to a sibling `.sql` file only when the directory is missing. The caller
  owns transaction boundaries, migration history and execution of trusted SQL.
* `PageCache(ttl=60, max_items=500, max_entries=50)` stores dictionaries by
  reference. Use `store((generation, key), page)` and `get((generation, key))`;
  a miss returns `None`. Don't mutate cached pages. Reads update LRU order,
  not age. Empty pages cost one item. A nonpositive TTL disables storage.
* `with checkout(factory, 5, acquire_timeout=1) as conn:` uses a pool's
  `connection(timeout=...)` context. The factory receives `acquire_timeout`
  only for bounded calls. `open_once(pool, lock, is_open, mark_open, timeout)`
  handles lazy startup with caller-owned state. Both accept `error=` for a
  driver-specific timeout type. This budget does not limit SQL execution.
* `get_table_stats(conn)` reads public-schema dead/live estimates from
  `pg_stat_user_tables` using tuple rows. The percentage is dead/live × 100,
  or zero if live is zero. `quote_identifier` accepts a single lowercase
  ASCII identifier, not qualified names or arbitrary SQL.

### Refresh workers

`claim_listener(key, conn, log, already_standing_by=False)` tries a session
advisory lock on a dedicated tuple-row connection. Retry only after a miss;
set `already_standing_by=True` to avoid repeated standby logs. On success,
keep the session open, then explicitly unlock or disconnect. Returning the
session to a pool does not release the lock.

Use a trusted search path and simple lowercase identifiers. Here `conn` is a
dedicated psycopg autocommit connection and `readings` is a populated
materialized view with a unique index covering every row:

```python
import logging
from time import monotonic
from postgres_readmodel import RefreshStatus, refresh_materialized_view

status = RefreshStatus("refresh_log")
status.ensure(conn)
status.started(conn, "readings")
start = monotonic()
try:
    mode = refresh_materialized_view(conn, "readings", logging.getLogger())
except Exception as exc:
    status.finished(conn, "readings", int((monotonic() - start) * 1000), False, str(exc))
    raise
else:
    status.finished(conn, "readings", int((monotonic() - start) * 1000), True)
```

Status writes never commit. Starting preserves the last completed verdict;
finishing increments the count and stores at most 1000 error characters.
`concurrently=False` selects a blocking refresh. `disk_full_fallback=True`
opts into one blocking retry on messages containing “no space left on device”
or “could not write to file”. It attempts a **connection-wide rollback**
first, so never enable it on a connection carrying unrelated writes.

### Build and test

`python -m pip wheel --no-deps -w dist .` builds the Python wheel. Install
with `python -m pip install dist/*.whl` in a fresh virtual environment.
The example SQL is installed under `share/postgres-readmodel-kit/kit.sql`
relative to the installation data prefix. No database driver is bundled.

Run `python -m unittest -v test_helpers` without a database.

## Integration tests

Use a separate empty disposable database: tests create and drop `rm` with
CASCADE. Python and psycopg are only needed for tests.

```sh
createdb kit_test
python -m pip install 'psycopg[binary]==3.2.13'
KIT_TEST_DSN='dbname=kit_test' python -m unittest -v test_helpers test_kit
```

CI runs PostgreSQL 15–18. Independent connections exercise overlapping workers,
rollback, reader visibility and writer contention. Lock tests check actual
blocking PIDs rather than assuming a query started after a fixed delay.

MIT licensed.
