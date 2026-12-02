# Read a field from a JSON document

Enable the `json` feature on `rca-sqlite` to select fields by their Rust model names.
If the application derives serde traits, add `serde` with its `derive` feature to the application as well.
Neither the JSON feature nor the query requires an RCA Store.

Suppose a delivery stores an optional list of stops. Its final stop has the encoded key `"place.name"`.
This query binds the complete path as a parameter. The dot in that key does not start another path segment.

```rust
use std::num::NonZeroUsize;

use rca_sqlite::diesel::{self, prelude::*};
use rca_sqlite::json::{Decoded, Document, JsonFields};
use serde::{Deserialize, Serialize};

diesel::table! { deliveries(id) { id -> Integer, route -> Nullable<Jsonb>, } }

#[derive(Serialize, Deserialize, JsonFields)]
struct Route { stops: Option<Vec<Stop>> }

#[derive(Serialize, Deserialize, JsonFields)]
struct Stop { #[serde(rename = "place.name")] place: Option<String> }

fn last_place(conn: &mut SqliteConnection, id: i32) -> QueryResult<Option<Decoded<Option<String>>>> {
    let place = Route::JSON_STOPS.path().present()
        .index_from_end(NonZeroUsize::MIN).field(Stop::JSON_PLACE);
    deliveries::table.find(id)
        .select(Document::<Route, _>::new(deliveries::route).at(place))
        .first(conn)
}
```

For a matching delivery, the outer `Option` tells you whether SQLite found the field.
An absent stop, a missing field, and a SQL NULL document all return `None`.
A present JSON `null` returns `Some(Decoded(None))`.
If the stored value is a number, the string decoder returns an error.
To distinguish a SQL NULL document from a missing field, also select `deliveries::route.is_null()`.
No matching delivery is a separate query error.

`JsonFields` accepts named structs and externally tagged enums with ordinary serde representations.
An enum needs at least one newtype variant. It can also contain unit variants, which have no payload constant.
For a member such as `delivery_id` or `café`, use `JSON_DELIVERY_ID` or `JSON_CAFÉ`.
If the uppercase spelling is not a valid Rust identifier, the constant keeps the original name after `JSON_`.
If two members would produce the same constant, both keep their original names after `JSON_`.
For example, a model with both `id` and `_id` uses `JSON_id` and `JSON__id`, respectively.
These rules affect the Rust constants, not the stored JSON keys.
Use explicit member renames. The derive rejects `rename_all`, custom field codecs, and flattening.
The application still owns the mapping from a column to a model. A Rust declaration does not constrain existing rows.

### Use a column name as a JSON key

If the Rust field, SQL column, and JSON key have the same name, neither Diesel nor serde needs a rename.
For a name such as `display.title-v1`, `diesel print-schema` gives the column a Rust identifier: `display_title_v1`.
Leave the generated schema unchanged. Its `diesel::table!` calls need the name `diesel` in the module that contains them. If your only database dependency is `rca-sqlite`, import its driver inside that module:

```rust
mod schema {
    use rca_sqlite::diesel;
    include!("generated-schema.rs");
}
```

If your manifest names the dependency `database`, use `database::diesel` instead. The [packaged consumer](../../tests/downstream-sqlite-dsl/tests/expressions.rs) reads a renamed column through a Cargo alias without editing the generated schema.
On the model field, use `#[diesel(column_name = display_title_v1)]` and `#[serde(rename = "display.title-v1")]`.
Only the serde attribute needs the physical spelling in the model. Serde does not infer that spelling from Diesel.

If both names must stay equal, compare `Entry::JSON_TITLE.key()` with `<entries::display_title_v1 as diesel::Column>::NAME` in a test.
Here, `Entry` derives `JsonFields`, and its Rust field is `title`.
This check also works with a handwritten schema. For independent SQL and JSON names, omit the equality check.

### Keep existing SQL and JSON names

For a shared file, specify the date format as well as the key.
The [date example](../../tests/downstream-sqlite/src/json_storage/dates.rs) keeps one Rust field in SQL column `last_modified` and JSON key `updatedAt`.
Diesel uses the column name. Serde and `JsonFields` use the encoded key. Neither attribute overrides the other.
The application reads UTC date text with either whole seconds or milliseconds and writes three fractional digits.
For example, the instant 125 milliseconds before the Unix epoch becomes `"1969-12-31 23:59:59.875"`.
This matches the [configured StructuredQueries date coder](https://github.com/pointfreeco/swift-structured-queries/blob/72d536d5f0319097612bea961e356f4223efd926/Sources/StructuredQueriesCore/Internal/JSONCoders.swift#L3-L20), not a timestamp policy of RCA.

## Store a whole model as JSON text

Use `Decoded<T>` with a Diesel `Json` or `Text` column to write and read a serde model directly.
This does not require `JsonFields` or an intermediate `serde_json::Value`.
Serde controls the field names and representation. The same code works with nested models.

In the migration, declare the column as `settings TEXT NOT NULL CHECK(json_valid(settings))`.
Use `TEXT` even when the Diesel schema below says `Json`. A SQLite column declared as `JSON` can store the JSON text `42` as an integer instead. The text codec would then reject the value on read.

```rust
use rca_sqlite::diesel::{self, prelude::*};
use rca_sqlite::json::Decoded;
use serde::{Deserialize, Serialize};

diesel::table! { preferences (id) { id -> Integer, settings -> Json, } }

#[derive(Debug, Deserialize, Serialize)]
struct Settings { alerts: bool }

fn save(conn: &mut SqliteConnection, key: i32, value: &Settings) -> QueryResult<Settings> {
    diesel::insert_into(preferences::table)
        .values((preferences::id.eq(key), preferences::settings.eq(Decoded(value))))
        .returning(preferences::settings)
        .get_result::<Decoded<Settings>>(conn)
        .map(|stored| stored.0)
}
```

For a nullable column, bind `None::<Decoded<Settings>>` to store SQL NULL.
Bind `Decoded(None::<Settings>)` to store JSON `null`. Load `Option<Decoded<Option<Settings>>>` to distinguish them.
The codec rejects values that SQLite did not store as TEXT. Invalid JSON and incorrect model data retain the original serde error.
For a JSONB column, see [Accept JSONB from another writer](#accept-jsonb-from-another-writer).

## Edit a document or select its elements

To insert an array element on SQLite 3.53.0 or later, give the document an array path, an index, and the model value.
Use `insert_at` for a `Json` column and `insert_at_binary` for a `Jsonb` column. For example, given the `Route` and `Stop` models above and a non-null JSONB column:

```rust
diesel::table! { plans(id) { id -> Integer, route -> Jsonb, } }

let stops = Route::JSON_STOPS.path().present();
let stop = Stop { place: Some("York".into()) };
let updated = Document::<Route, _>::new(plans::route).insert_at_binary(stops, 1, &stop)?;
diesel::update(plans::table.find(7)).set(plans::route.eq(updated)).execute(conn)?;
```

For an existing array, index 1 inserts before its second element. An index equal to its length appends; a larger index leaves it unchanged.
The compiler checks the document model, array path, and element type together. A serialisation error is returned before the update is constructed.
If the path is supplied at runtime rather than derived from a model, the lower-level `array_insert` and `array_insert_binary` functions still accept a bound SQLite path.

For a model edit with Diesel's JSON functions, bind `path.as_str()` as the path.
Use `let text = path.encode(&value)?.to_string();` to encode the replacement.
Pass `diesel::dsl::json::<Text, _>(&text)` as the JSON value, where `Text` is `diesel::sql_types::Text`.
Without `json(...)`, SQLite inserts the text `"[1]"` as a string, not an array.
The [edit examples](../../crates/rca-sqlite/tests/json_edits.rs) show replacement, merge patch, and insertion before an existing array element.
Edits apply in order. Removing index zero twice removes two different elements.

To filter elements inside SQLite, join the hidden `json` input of `json_each` or `jsonb_each` to the parent column.
Declare the key and value types for the expected shape. An array index is an integer. An object key is text.
The [standalone query](../../tests/downstream-sqlite/src/json_relation.rs) compares two elements from the same parent.
It checks the JSON kind before comparing numbers: JSON `true` and `1.0` can both compare equal to the SQL integer `1`.
The [grouped projection](../../crates/rca-sqlite/tests/json_groups.rs) groups two child collections separately to avoid multiplying their rows.

## Accept JSONB from another writer

Use a SQLite `BLOB` column, declared as `Jsonb` in Diesel. To store a model,
pass `Decoded(&model)` to `to_jsonb`. This binds JSON as text and lets SQLite
write its own binary format. There is no need to build a `serde_json::Value` first.

To read the whole model, use `Document::at(Path::root())`. SQLite converts
the stored value to ordinary JSON in that query. This also works when another
writer used JSON5, for example a hexadecimal number such as `0x2a`.

```rust
use rca_sqlite::diesel::{self, prelude::*};
use rca_sqlite::json::{Decoded, Document, Path, to_jsonb};
use serde::{Deserialize, Serialize};

diesel::table! { preferences (id) { id -> Integer, settings -> Jsonb, } }

#[derive(Debug, Deserialize, Serialize)]
struct Settings { alerts: bool }

fn save(conn: &mut SqliteConnection, key: i32, value: &Settings) -> QueryResult<()> {
    diesel::insert_into(preferences::table)
        .values((preferences::id.eq(key), preferences::settings.eq(to_jsonb(Decoded(value)))))
        .execute(conn)?;
    Ok(())
}

fn load(conn: &mut SqliteConnection, key: i32) -> QueryResult<Option<Decoded<Settings>>> {
    preferences::table.find(key)
        .select(Document::<Settings, _>::new(preferences::settings).at(Path::root()))
        .first(conn)
}
```

For a nullable `Jsonb` column, use `.nullable()` on the encoded expression.
To distinguish SQL NULL from JSON `null` when reading, use `Option<Settings>`
as the document model: the two results are `None` and `Some(Decoded(None))`.
If accepting untrusted binary data, validate it at the write boundary with
SQLite's [strict JSONB check](https://sqlite.org/json1.html#jvalid), `json_valid(value, 8)`.
Reading one value successfully does not validate the entire document.
The [standalone example](../../tests/downstream-sqlite/src/json_storage.rs) shows a write that returns the stored model.
