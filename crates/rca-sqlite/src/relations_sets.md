# Combining typed queries

Diesel's `union`, `union_all`, `intersect`, and `except` require the same
SQL types on both sides, including nullability. SQLite removes duplicates
for all but `UNION ALL`; for these comparisons it treats two NULLs as equal.
Specify the final order on the compound, not just on its inputs. Diesel's
`PositionalOrderDsl::positional_order_by(1)` orders by the first output column.
Diesel does not check that such an ordinal names an output column.

For a recursive CTE, use [`recursive_union`] when each distinct result row must appear once.
Use [`recursive`] to keep repeated rows. Both work with a tracked reader if the final statement is a select.
A write with `RETURNING` produces rows but is not a select:

```compile_fail,E0277
use rca_sqlite::diesel::{self, prelude::*, sql_types::Integer};
use rca_sqlite::{QueryReader, relational::cte};
diesel::table! { cards (id) { id -> Integer, } }
diesel::view! { chosen { id -> Integer, } }
fn invalid(db: &mut QueryReader<'_>) {
    let ids = cte(chosen::view, diesel::select((1_i32.into_sql::<Integer>(),)));
    let write = diesel::delete(cards::table.find(1)).returning(cards::id);
    let _ = db.load::<i32>(ids.apply(write));
}
```

```compile_fail,E0271
use rca_sqlite::diesel::{self, prelude::*, sql_types::{Integer, Text}};
let ids = diesel::select(7_i32.into_sql::<Integer>());
let names = diesel::select("seven".into_sql::<Text>());
let invalid = ids.union(names);
```

An inactive input is an application decision: omit it and execute the surviving
query without a set operator. If neither input is active, do not submit a
read. An active query returning no rows still participates in the operation.
For example, intersecting with an empty result returns no rows; omitting that
input leaves the other query's rows and duplicates intact.

For an aggregate query, group by the non-aggregated key before selecting it
alongside a count. Do not use an ungrouped column as a representative row:

```compile_fail,E0277
use rca_sqlite::diesel::{self, dsl::count_star, prelude::*};
diesel::table! { cards (id) { id -> Integer, list_id -> Integer, } }
let invalid = cards::table.select((cards::list_id, count_star()));
```

Diesel's ordinary `limit` and `offset` each take an `i64`, not an expression
or an `Option`. Apply a modifier only when its value is present to retain
the old clause. To replace a whole page, select the new pair of bounds
before applying it to an unpaginated query; otherwise an old offset may
survive the new limit. This is not a general operation for merging statements.
If SQLite must compute a bound, use fixed SQL with bound values, such as
`LIMIT (?1 + 1) OFFSET (?1 * ?2)`; never interpolate input.

```compile_fail,E0308
use rca_sqlite::diesel::{self, dsl::sql, prelude::*, sql_types::BigInt};
diesel::table! { cards (id) { id -> Integer, } }
let invalid = cards::table.limit(sql::<BigInt>("2 + 1"));
```
