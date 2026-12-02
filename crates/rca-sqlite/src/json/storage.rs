//! Stores a serde model as JSON text or SQLite's binary JSON.

use std::fmt::Debug;

use diesel::{
    deserialize::{self, FromSql, FromSqlRow},
    expression::AsExpression,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{Json, Jsonb, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use serde::{Serialize, de::DeserializeOwned};

#[diesel::declare_sql_function]
extern "SQL" {
    /// Converts bound JSON text to SQLite's binary JSON in the same statement.
    ///
    /// Pass `Decoded(&model)` to store a serde model in a `Jsonb` column.
    /// SQLite receives text, so numbers such as `3456` cannot be mistaken
    /// for bytes already in its binary format. Invalid JSON fails the statement.
    /// Use [`Document::at`](super::Document::at) with [`Path::root`](super::Path::root)
    /// to load the whole model, including JSONB produced by another writer.
    #[sql_name = "jsonb"]
    fn to_jsonb(value: Text) -> Jsonb;
}

/// A Rust value stored as JSON text or read from a [`Document::at`](super::Document::at) selection.
///
/// Bind `Decoded(&value)` to write a model without cloning it. Load `Decoded<T>`
/// to read it back. Declare the column as `TEXT` in the SQLite migration, even
/// if Diesel calls it `Json`. A SQLite column declared as `JSON` can turn
/// numeric text into an integer or real value, which this codec rejects.
/// A non-text column value fails to decode. A serde error remains the cause of
/// Diesel's serialisation or deserialisation error. This codec does not read JSONB blobs.
///
/// For a nullable column, `None::<Decoded<T>>` means SQL NULL.
/// `Decoded(None::<T>)` stores the four characters `null` as JSON text.
#[derive(AsExpression, Clone, Debug, Eq, FromSqlRow, PartialEq)]
#[diesel(sql_type = Text)]
#[diesel(sql_type = Json)]
pub struct Decoded<T>(
    /// The model to write, or the value read from SQLite.
    pub T,
);

impl<T: DeserializeOwned> FromSql<Text, Sqlite> for Decoded<T> {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("expected JSON stored as SQLite TEXT".into());
        }
        // Diesel converts the database encoding to UTF-8 and rejects invalid text.
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        Ok(Self(serde_json::from_str(&text)?))
    }
}

impl<T: Debug + Serialize> ToSql<Text, Sqlite> for Decoded<T> {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        out.set_value(serde_json::to_string(&self.0)?);
        Ok(IsNull::No)
    }
}

impl<T: DeserializeOwned> FromSql<Json, Sqlite> for Decoded<T> {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        <Self as FromSql<Text, Sqlite>>::from_sql(bytes)
    }
}

impl<T: Debug + Serialize> ToSql<Json, Sqlite> for Decoded<T> {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        <Self as ToSql<Text, Sqlite>>::to_sql(self, out)
    }
}
