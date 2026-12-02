# Search text in a SQLite database

Use an FTS5 index to find words in a title or body. For an exact tag or record ID, use equality on the base table.
If the application requires FTS5, set `require_fts5(true)` on the [database builder](sqlite.md). This checks the engine at open. It does not create an index.

## Search a title and body

Suppose your migration creates `card_search` with FTS5 columns `title` and `body`. Declare the two hidden columns in Diesel too.
The cursor uses the SQL name of the index. The hidden `rank` column holds the score during a search.

```rust
use rca_sqlite::diesel::{self, prelude::*};
use rca_sqlite::fts::{self, Pattern};

diesel::table! {
    card_search (rowid) {
        rowid -> BigInt,
        #[sql_name = "card_search"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
        body -> Nullable<Text>,
    }
}

fn search(conn: &mut SqliteConnection, input: &str) -> QueryResult<Vec<(i64, Option<String>)>> {
    let index = fts::index(card_search::cursor, card_search::rank);
    card_search::table
        .filter(index.matches(Pattern::Phrase(input)))
        .filter(index.weighted([fts::weight(card_search::title, 4.0)]))
        .order((card_search::rank.asc(), card_search::rowid.asc()))
        .select((card_search::rowid, index.highlight(card_search::title, "[", "]")?))
        .load(conn)
}
```

`Pattern::Phrase("fern OR moss")` searches for the three consecutive tokens “fern”, “OR”, and “moss”.
`Pattern::Expression("fern OR moss")` searches for either plant. Both forms bind the input as a SQL parameter.
Only the expression form interprets FTS5 operators. Invalid grammar returns a query error.
Both pattern forms reject an embedded NUL when the query runs.
For a title-only search, replace the first filter's predicate with `fts::matches(card_search::title, Pattern::Phrase(input))`.

The example gives title matches four times the weight of body matches. Lower scores sort first, and the row ID breaks ties.
The query names the title column for both ranking and highlighting. A migration can reorder the physical columns without switching those operations to the body.

To show a short passage, select `index.snippet(card_search::body, "[", "]", "…", 12)?`. This passage contains at most 12 tokens. Valid limits are 1–64.
The output includes the supplied markers. It is not escaped HTML.
The expression rejects a NUL in a marker or ellipsis before the query runs. For stored text, these SQLite functions truncate output at NUL.
The [query examples](../../crates/rca-sqlite/tests/fts_queries.rs) also show an alias and a left join without a matching search row.

## Search through a view or a common table expression

A view can return a cursor from `main.card_search` even when a temporary index also has the name `card_search`.
The two indexes can have different column orders. The search needs the column order from the index that supplied the cursor.

If a view or common table expression returns a cursor, name the database that owns the index:

```rust
let index = fts::index(card_search::cursor, card_search::rank).in_schema("main")?;
```

Use `"temp"` for a temporary index. On your own Diesel connection, use the attachment name for an attached index.
An RCA `Database` does not support attached databases.
This choice controls how RCA finds columns for weights, highlights, and snippets. It does not change the query's data source.
Without that choice, a same-named common table expression cannot supply column positions for these operations.
The cursor column must keep the name of the physical index.
If the query renames the cursor or combines different indexes, calculate these values at each index before you combine the rows.

When creating a database, leave the name `main.pragma_table_info` free. A table or view with that name hides the SQLite function that RCA uses to find column positions. A common table expression does not hide it. Plain `MATCH` queries do not need that function.

If an existing database already uses the name, you do not have to rename it. Inside one `Database::read_with` call, run the standalone `PRAGMA main.table_info('your_index')` statement, then bind the returned column positions in your FTS query. Keep the index name in application SQL and bind the user's search text. Do not save the positions between reads: a migration can reorder the columns. The [working example](../../crates/rca-sqlite/tests/fts_queries/shadowed_metadata.rs) ranks results and marks the title while another connection changes the schema.

## Keep the index correct after edits

An external-content index stores search terms but reads the original text from another table.
For example, an index on cards can include names from a shared tag table. A rename from `garden` to `orchard` changes every linked card.
Rerunning a search cannot repair an index that still contains `garden`.

The application owns this maintenance. For existing rows, rebuild the index as part of the migration.
For later writes, install persistent triggers that update the index in the same transaction as the base rows.
An edit removes the old indexed text before it adds the new text. A link move changes both the old and new card.
Connection-local triggers do not cover writes from another connection.

The [single-table migration](../../crates/rca-sqlite/tests/database_cases/setup/installed.rs) shows the rebuild and the insert, update, and delete triggers.
The [shared-tag example](../../crates/rca-sqlite/tests/fts_maintenance.rs) checks a rename, a link move from another connection, a list change, and rollback against the base tables.
