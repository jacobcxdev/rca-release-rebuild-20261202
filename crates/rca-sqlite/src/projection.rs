//! Projects one stored column by its declared key, preserving SQLite name resolution.

use diesel::query_builder::{AstPass, Query, QueryFragment, QueryId};
use diesel::query_dsl::RunQueryDslSupport;
use diesel::query_source::{Column, ColumnHasTable, NamedTable, Table};
use diesel::sql_types::{BigInt, Binary, Integer, Text, Untyped};
use diesel::sqlite::Sqlite;
use diesel::{OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection, sql_query};
use std::{
    any::Any,
    hash::{Hash, Hasher},
    marker::PhantomData,
    sync::Arc,
};

use crate::{ReadResult, Request};

/// A SQLite column type with a built-in owned decoder: `Text`, `Integer`, `BigInt`, or `Binary`.
pub trait Primitive: sealed::Primitive {
    /// The corresponding owned Rust value.
    type Value;
}

/// Keeps the set of scalar decoders under this crate's control.
mod sealed {
    /// Restricts reusable answers to known primitive Diesel decoders.
    pub trait Primitive {}
}

/// Identifies the complete input to a stored scalar projection.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct KnownRow {
    /// Table name supplied by Diesel, without its schema.
    table: Box<str>,
    /// A declared schema, or none for normal SQLite name resolution.
    schema: Option<Box<str>>,
    /// Declared primary-key column name.
    key: &'static str,
    /// Name of the returned scalar column.
    column: &'static str,
    /// Value of the primary key in this request.
    id: i64,
}

/// Requests an optional stored scalar from the referenced table.
#[derive(Clone, Debug)]
pub struct Projection<T> {
    /// Identifies the request when equal observations share their results.
    address: KnownRow,
    /// Quoted SQL before its one bound value. A cloned request shares the text.
    select: Arc<str>,
    /// Selects the decoder without storing a result in the request.
    value: PhantomData<fn() -> T>,
}

impl<T> PartialEq for Projection<T> {
    fn eq(&self, other: &Self) -> bool {
        self.address == other.address
    }
}

impl<T> Eq for Projection<T> {}

impl<T> Hash for Projection<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.address.hash(state);
    }
}

/// Borrows the SQL text. SQLite still prepares it under the current access policy.
struct Select<'a> {
    /// Quoted statement text before the placeholder.
    sql: &'a str,
    /// Bound key value, never inserted into the SQL text.
    id: i64,
}

impl Query for Select<'_> {
    type SqlType = Untyped;
}

impl QueryId for Select<'_> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl RunQueryDslSupport for Select<'_> {}

impl QueryFragment<Sqlite> for Select<'_> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> diesel::QueryResult<()> {
        pass.unsafe_to_cache_prepared();
        pass.push_sql(self.sql);
        pass.push_bind_param::<BigInt, _>(&self.id)
    }
}

/// SQL type of the declared primary key on the selected column's table.
type KeySql<C> = <<<C as Column>::Table as Table>::PrimaryKey as diesel::Expression>::SqlType;

/// Selects a Diesel column by its table's declared integer key.
///
/// Pass an `i32` for an `Integer` key or an `i64` for a `BigInt` key.
/// SQLite resolves unqualified tables on the reader, including TEMP shadows.
/// Schema-qualified declarations retain their schema.
/// A missing row returns `None`. A different physical key layout still uses
/// the declared key for the query but does not qualify for selective refresh.
/// An `Integer` column holding a value outside the range of `i32` returns a
/// decoding error. Declare a `BigInt` column to read the full SQLite integer.
///
/// Text keys do not identify a SQLite row by its integer rowid:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel;
/// use rca_sqlite::by_key;
/// diesel::table! { labels (name) { name -> Text, title -> Text, } }
/// let _ = by_key(labels::title, String::from("home"));
/// ```
#[expect(
    clippy::needless_pass_by_value,
    reason = "callers pass a Diesel column by value, as in Diesel query expressions"
)]
pub fn by_key<C>(
    column: C,
    id: <KeySql<C> as Primitive>::Value,
) -> Projection<<C::SqlType as Primitive>::Value>
where
    C: Column,
    C::SqlType: Primitive,
    C::Table: Default + NamedTable,
    <C::Table as Table>::PrimaryKey: Column<Table = C::Table>,
    KeySql<C>: Primitive,
    <KeySql<C> as Primitive>::Value: Into<i64>,
{
    let table = ColumnHasTable::table(&column);
    let address = KnownRow {
        table: NamedTable::table(&table).into(),
        schema: table.schema().map(Into::into),
        key: <<C::Table as Table>::PrimaryKey as Column>::NAME,
        column: C::NAME,
        id: id.into(),
    };
    let mut target = String::new();
    if let Some(schema) = &address.schema {
        target.push_str(&quote(schema));
        target.push('.');
    }
    target.push_str(&quote(&address.table));
    let select = format!(
        "SELECT target.{} AS value FROM {target} AS target WHERE target.{} = ",
        quote(address.column),
        quote(address.key)
    )
    .into();
    Projection {
        address,
        select,
        value: PhantomData,
    }
}

/// Quotes one SQLite identifier, never a SQL fragment.
pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Uses a concrete Diesel decoder, never a callback supplied with the request.
macro_rules! primitive {
    ($sql:ty, $rust:ty) => {
        primitive!($sql, $rust, $sql, $rust);
    };
    ($sql:ty, $rust:ty, $wire_sql:ty, $wire:ty $(, $narrow:path)?) => {
        impl sealed::Primitive for $sql {}
        impl Primitive for $sql {
            type Value = $rust;
        }

        impl Request for Projection<$rust> {
            type Output = Option<$rust>;

            fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
                #[derive(QueryableByName)]
                struct Cell {
                    #[diesel(sql_type = $wire_sql)]
                    value: $wire,
                }

                let value = Select {
                    sql: &self.select,
                    id: self.address.id,
                }
                .get_result::<Cell>(conn)
                .optional()?
                .map(|cell| cell.value);
                $(let value = value.map($narrow).transpose().map_err(|error| {
                    diesel::result::Error::DeserializationError(Box::new(error))
                })?;)?
                Ok(value)
            }
        }
    };
}

primitive!(Text, String);
primitive!(BigInt, i64);
primitive!(Binary, Vec<u8>);
// SQLite stores signed 64-bit integers. Narrow only after reading all bits.
primitive!(Integer, i32, BigInt, i64, i32::try_from);

#[cfg(test)]
mod tests {
    use super::*;

    mod scalars;
    mod schema;

    #[test]
    fn borrowed_select_keeps_raw_sql_and_bind_debug_output() {
        let prefix = r#"SELECT target."bo""dy" AS value FROM "te""mp"."ta""ble" AS target WHERE target."i""d" = "#;
        let held = Select {
            sql: prefix,
            id: 81,
        };
        let ordinary = sql_query(format!("{prefix}?")).bind::<BigInt, _>(81_i64);
        assert_eq!(
            diesel::debug_query::<Sqlite, _>(&held).to_string(),
            diesel::debug_query::<Sqlite, _>(&ordinary).to_string(),
        );
    }
}

/// Tells the registry whether an exact key can identify one stored row.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Shape {
    /// The query must run normally.
    Opaque,
    /// The declared key is the main table's rowid alias.
    Row,
}

/// Only the library's sealed projections qualify; application requests stay opaque.
pub(crate) fn known_row(request: &dyn Any) -> Option<&KnownRow> {
    if let Some(row) = request.downcast_ref::<Projection<String>>() {
        return Some(&row.address);
    }
    if let Some(row) = request.downcast_ref::<Projection<Vec<u8>>>() {
        return Some(&row.address);
    }
    if let Some(row) = request.downcast_ref::<Projection<i64>>() {
        return Some(&row.address);
    }
    request
        .downcast_ref::<Projection<i32>>()
        .map(|row| &row.address)
}

impl KnownRow {
    /// An unqualified name may resolve to a temporary object instead of main.
    pub(crate) fn main_projection(&self) -> bool {
        self.schema
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("main"))
    }

    /// A previous main-file result cannot certify a newly shadowed table.
    pub(crate) fn resolves_to_main(&self, conn: &mut SqliteConnection) -> bool {
        resolves_to_main(conn, &self.table, self.schema.as_deref())
    }

    /// Tests whether a committed change names a different table or key.
    pub(crate) fn disjoint(&self, table: &str, id: i64) -> bool {
        self.id != id || !self.table.eq_ignore_ascii_case(table)
    }

    /// Checks the key and selected column on the table this connection resolves.
    pub(crate) fn shape(&self, conn: &mut SqliteConnection) -> Shape {
        if self.resolves_to_main(conn) {
            shape(conn, &self.table, self.key, self.column)
        } else {
            Shape::Opaque
        }
    }
}

/// One named object in SQLite's `table_list` or `index_list` result.
#[derive(QueryableByName)]
struct Object {
    /// The returned name confirms that this result contains a real object.
    #[diesel(sql_type = Text, column_name = "name")]
    _name: String,
}

/// An unqualified table resolves to main only when TEMP has no matching object
/// and the caller separately verifies the real main table under the same snapshot.
fn resolves_to_main(conn: &mut SqliteConnection, table: &str, schema: Option<&str>) -> bool {
    if let Some(schema) = schema {
        return schema.eq_ignore_ascii_case("main");
    }
    sql_query(format!("PRAGMA temp.table_list({})", quote(table)))
        .load::<Object>(conn)
        .is_ok_and(|rows| rows.is_empty())
}

/// The table properties returned by SQLite's `table_list` pragma.
#[derive(QueryableByName)]
struct Relation {
    /// SQLite distinguishes ordinary tables from views and virtual tables.
    #[diesel(sql_type = Text, column_name = "type")]
    kind: String,
    /// Total number of columns, including generated and hidden columns.
    #[diesel(sql_type = Integer)]
    ncol: i32,
    /// Nonzero when the table was declared `WITHOUT ROWID`.
    #[diesel(sql_type = Integer)]
    wr: i32,
}

/// A column description returned by SQLite's `table_xinfo` pragma.
#[derive(QueryableByName)]
struct Field {
    /// The stored column name, preserving the schema's spelling.
    #[diesel(sql_type = Text)]
    name: String,
    /// Declared SQL type; only an exact `INTEGER` key can alias the rowid.
    #[diesel(sql_type = Text, column_name = "type")]
    declared: String,
    /// One-based position in the primary key, or zero for other columns.
    #[diesel(sql_type = Integer)]
    pk: i32,
    /// Nonzero for a hidden or generated column.
    #[diesel(sql_type = Integer)]
    hidden: i32,
}

/// Requires an ordinary index-free table with one stored integer primary key.
fn shape(conn: &mut SqliteConnection, table: &str, key: &str, projection: &str) -> Shape {
    if table.is_empty() || table.to_ascii_lowercase().starts_with("sqlite_") {
        return Shape::Opaque;
    }
    let table = quote(table);
    let Ok(shape) =
        sql_query(format!("PRAGMA main.table_list({table})")).get_result::<Relation>(conn)
    else {
        return Shape::Opaque;
    };
    if shape.kind != "table" || shape.wr != 0 {
        return Shape::Opaque;
    }
    let Ok(fields) = sql_query(format!("PRAGMA main.table_xinfo({table})")).load::<Field>(conn)
    else {
        return Shape::Opaque;
    };
    if usize::try_from(shape.ncol) != Ok(fields.len())
        || fields
            .iter()
            .any(|field| field.hidden != 0 || field.name.eq_ignore_ascii_case("_rowid_"))
        || fields.iter().filter(|field| field.pk != 0).count() != 1
        || !fields
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(projection))
    {
        return Shape::Opaque;
    }
    if !fields.iter().any(|field| {
        field.pk == 1
            && field.name.eq_ignore_ascii_case(key)
            && field.declared.eq_ignore_ascii_case("INTEGER")
    }) {
        return Shape::Opaque;
    }
    // An inline INTEGER PRIMARY KEY DESC has a separate index. Also exclude
    // arbitrary index expressions and comparators, as on the original writer.
    if sql_query(format!("PRAGMA main.index_list({table})"))
        .load::<Object>(conn)
        .is_ok_and(|indexes| indexes.is_empty())
    {
        Shape::Row
    } else {
        Shape::Opaque
    }
}
