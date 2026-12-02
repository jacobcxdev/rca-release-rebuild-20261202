//! Deserialises a selected JSON value without conflating JSON null and SQL NULL.

use std::marker::PhantomData;

use diesel::{
    Expression, QueryResult,
    deserialize::{self, FromSql},
    dsl::RetrieveAsObjectSqlite,
    expression::{AppearsOnTable, SelectableExpression, ValidGrouping},
    expression_methods::{AnyJsonExpressionMethods, SqliteAnyJsonExpressionMethods},
    query_builder::{AstPass, QueryFragment, QueryId},
    sql_types::{Json, Jsonb, Nullable, SqlType, Text},
    sqlite::{Sqlite, SqliteValue},
};
use serde::{Serialize, de::DeserializeOwned};

use super::{Decoded, Path, array_insert, array_insert_binary};

/// Associates a SQLite JSON or JSONB expression with its stored Rust model.
#[derive(Debug, Clone, Copy)]
pub struct Document<Model, Column> {
    /// The Diesel expression for the JSON document.
    column: Column,
    /// Identifies the Rust model for this document.
    model: PhantomData<fn() -> Model>,
}

impl<Model, C: AnyJsonExpressionMethods> Document<Model, C> {
    /// Associates the column with a Rust model without reading or validating
    /// stored data. [`Document::at`] decodes only the selected value. A missing
    /// path yields `None`; a present value of the wrong type fails to decode.
    #[must_use]
    pub const fn new(column: C) -> Self {
        Self {
            column,
            model: PhantomData,
        }
    }

    /// Selects a path as JSON, including scalars. Load `Option<Decoded<T>>`:
    /// SQL NULL input and a missing path return `None`; a present JSON null
    /// decodes as `Some(Decoded(None))` for an optional member.
    ///
    /// The output type comes from the member, not from the caller:
    ///
    /// ```compile_fail
    /// use rca_sqlite::diesel::{self, prelude::*};
    /// use rca_sqlite::json::{Decoded, Document, JsonFields};
    /// diesel::table! { docs(id) { id -> Integer, body -> Json, } }
    /// #[derive(JsonFields)] struct Job { title: String }
    /// fn read(conn: &mut SqliteConnection) -> QueryResult<Option<Decoded<i32>>> {
    ///     docs::table.select(Document::<Job, _>::new(docs::body).at(Job::JSON_TITLE.path())).first(conn)
    /// }
    /// ```
    #[must_use]
    pub fn at<V>(&self, path: Path<Model, V>) -> Selection<C, V>
    where
        C: Clone,
    {
        Selection {
            expression: JsonInput(self.column.clone()).retrieve_as_object_sqlite(path.path),
            model: PhantomData,
        }
    }

    /// Inserts a model value before a zero-based array index in a JSON text document.
    ///
    /// An index equal to the array length appends the value; a larger index
    /// leaves the array unchanged. Requires SQLite 3.53.0 or later.
    ///
    /// The array's element type determines the value type:
    ///
    /// ```compile_fail,E0308
    /// use rca_sqlite::diesel;
    /// use rca_sqlite::json::{Document, Path};
    /// diesel::table! { docs(id) { id -> Integer, body -> Json, } }
    /// let doc = Document::<Vec<i32>, _>::new(docs::body);
    /// let _ = doc.insert_at(Path::root(), 0, &"not an integer");
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the original serde error if the element cannot be represented as JSON.
    pub fn insert_at<T: Serialize>(
        self,
        array: Path<Model, Vec<T>>,
        index: usize,
        value: &T,
    ) -> serde_json::Result<array_insert<C, String, serde_json::Value>>
    where
        C: Expression<SqlType = Json>,
    {
        let element = array.index(index);
        let value = element.encode(value)?;
        Ok(array_insert(self.column, element.path, value))
    }

    /// Inserts a model value before an array index and preserves JSONB storage.
    ///
    /// The index and SQLite version requirements are the same as for [`Self::insert_at`].
    /// A scalar field cannot be used as the target array:
    ///
    /// ```compile_fail,E0308
    /// use rca_sqlite::diesel;
    /// use rca_sqlite::json::{Document, JsonFields};
    /// diesel::table! { docs(id) { id -> Integer, body -> Jsonb, } }
    /// #[derive(JsonFields)] struct Job { priority: i32 }
    /// let doc = Document::<Job, _>::new(docs::body);
    /// let _ = doc.insert_at_binary(Job::JSON_PRIORITY.path(), 0, &5);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the original serde error if the element cannot be represented as JSON.
    pub fn insert_at_binary<T: Serialize>(
        self,
        array: Path<Model, Vec<T>>,
        index: usize,
        value: &T,
    ) -> serde_json::Result<array_insert_binary<C, String, serde_json::Value>>
    where
        C: Expression<SqlType = Jsonb>,
    {
        let element = array.index(index);
        let value = element.encode(value)?;
        Ok(array_insert_binary(self.column, element.path, value))
    }
}

/// Diesel SQL type for JSON text carrying one Rust type.
#[derive(Debug, SqlType)]
#[diesel(sqlite_type(name = "Text"))]
pub struct ModelValue<T: 'static>(PhantomData<fn() -> T>);

impl<T: DeserializeOwned + 'static> FromSql<ModelValue<T>, Sqlite> for Decoded<T> {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        Ok(Self(serde_json::from_str(&text)?))
    }
}

/// A selectable, nullable expression created by [`Document::at`].
#[derive(Debug, Clone)]
pub struct Selection<C, V> {
    /// Diesel's grouped SQLite `->` expression, including the bound path.
    expression: RetrieveAsObjectSqlite<JsonInput<C>, String>,
    /// Identifies the Rust type to decode from the selected JSON.
    model: PhantomData<fn() -> V>,
}

/// Accepts either JSON storage type without requiring SQLite-specific bounds from the caller.
#[derive(Debug, Clone)]
struct JsonInput<C>(C);

impl<C> Expression for JsonInput<C> {
    type SqlType = Nullable<Json>;
}

impl<C: QueryFragment<Sqlite>> QueryFragment<Sqlite> for JsonInput<C> {
    fn walk_ast<'b>(&'b self, pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        self.0.walk_ast(pass)
    }
}

impl<C, V: 'static> Expression for Selection<C, V> {
    type SqlType = Nullable<ModelValue<V>>;
}
impl<C: AppearsOnTable<QS>, QS, V: 'static> AppearsOnTable<QS> for Selection<C, V> {}
impl<C: SelectableExpression<QS>, QS, V: 'static> SelectableExpression<QS> for Selection<C, V> {}
impl<C: ValidGrouping<GB>, GB, V> ValidGrouping<GB> for Selection<C, V> {
    type IsAggregate = C::IsAggregate;
}
impl<C: QueryId, V> QueryId for Selection<C, V> {
    type QueryId = Selection<C::QueryId, ()>;
    const HAS_STATIC_QUERY_ID: bool = C::HAS_STATIC_QUERY_ID;
}
impl<C: QueryFragment<Sqlite>, V> QueryFragment<Sqlite> for Selection<C, V> {
    fn walk_ast<'b>(&'b self, pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        self.expression.walk_ast(pass)
    }
}
