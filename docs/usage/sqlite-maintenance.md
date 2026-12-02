# Inspect, test, and back up a local SQLite database

Use Diesel for queries and SQLite's own tools for inspection and backup. These workflows do not require an RCA Store. See [using SQLite](sqlite.md) to open and close a database.

## Inspect the installed schema

Run metadata queries in `Database::read_with` to inspect one committed snapshot. Use `main.sqlite_schema` for tables, views, indexes, and triggers in the database file. Pass `'main'` to each [table-valued PRAGMA](https://www.sqlite.org/pragma.html#pragfunc) so a same-named TEMP object cannot hide the installed one. Bind the object name instead of interpolating it into SQL:

```sql
SELECT name, pk, hidden FROM main.pragma_table_xinfo(?, 'main') ORDER BY cid;
SELECT cid, name FROM main.pragma_index_info(?, 'main') ORDER BY seqno;
SELECT "table", rowid, parent, fkid FROM main.pragma_foreign_key_check(?, 'main');
```

Bind table names to the first and third queries and an index name to the second. Keep `pk` as an integer: positive values identify the first, second, or later column of the primary key. `table_xinfo` includes generated columns that `table_info` omits.

The `main.` prefix selects the PRAGMA function. The `'main'` argument selects the schema to inspect. If the application has a main table named `pragma_index_info`, use a standalone PRAGMA for a fixed application index, such as `PRAGMA main.index_info('child_by_owner')`. Do not interpolate user input into the statement.

Keep every index term in `seqno` order. Decode `name` as `Option<String>` and keep its `cid`: an ordinary column has a non-negative ID and a name, an expression has ID `-2`, and the rowid has ID `-1`. Both negative IDs have a NULL name. Dropping unnamed terms would make an index on `(owner, lower(code), code)` look like an index on just `(owner, code)`.

For a foreign-key violation in a `WITHOUT ROWID` child table, read `rowid` as `Option<i64>`: NULL means the offending row has no rowid, not that the check passed. The [schema inspection example](../../tests/downstream-sqlite/tests/schema_inspection.rs) checks the main schema despite TEMP names on the reader and confirms the violation from a separate connection.

## Assert the result of a query

Use an isolated database file for each test. Assert the returned values and their order. Include a bind value that matches no rows, and a failing query that returns the expected error. Run `UPDATE … RETURNING` through `Database::write`; once the write returns successfully, read the file from another connection to check the commit. The [query example](../../tests/downstream-sqlite/tests/schema_inspection.rs) also checks that a reversed order, a different column, and a different bind give different answers.

For a SQL-shape diagnostic, build the same typed query with synthetic bind values before formatting it with Diesel's `debug_query`. Its output can include binds. Do not format a query containing private values and assume its output contains placeholders only. A matching SQL string does not prove the returned rows or the write.

## Back up a live file

Use [SQLite's online backup API](https://www.sqlite.org/backup.html) on separate connections, outside the owner's read and write callbacks. A copy of the main file alone can miss committed WAL pages. A successful checkpoint is not a backup.

The [stepped backup example](../../tests/downstream-sqlite/tests/online_backup.rs) uses `rusqlite` with its `backup` feature as a consumer dependency. It opens the source read-only without creating it and writes to a temporary database in the destination directory. After each partial step, the caller can report the page counts or cancel. Counts describe that step, not a monotonic percentage: another connection can commit while the backup is active and SQLite can restart the copy. The example gives a busy or locked database back to the caller for a later retry.

Publish only after the final step reports `Done`, the backup handle is dropped, and the destination is closed as a self-contained database. The example uses a no-overwrite publication and checks the saved rows through a fresh connection. A cancelled or failed backup never replaces a previous backup. This is a local file workflow, not a power-loss durability or remote-storage guarantee.

The example calls the progress callback only between steps. A small database can finish in one step without calling it. Use the successful return from `backup_to`, not the last page count, to signal that the backup was published.

## Restore without replacing an open database

Stop new work and await `Database::close`. Close other connections to the database to be retired. Restore the backup into a **new, unused pathname**, reopen that file, and verify the application rows before selecting it as the active database. Keep the old file until that check passes. Never rename new main-database bytes over a live owner or combine a restored file with another database's journal sidecars.
