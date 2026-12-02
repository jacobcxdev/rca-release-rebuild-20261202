//! Checks that JSON array inserts preserve both the caller's bind error and SQLite's storage type.

use diesel::{
    expression::AsExpression,
    prelude::*,
    result::Error::SerializationError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::Text,
    sqlite::Sqlite,
};
use serde_json::{Value, json};

use super::{array_insert, array_insert_binary};
use crate::{Fragment, json::to_jsonb};

/// Rejects invalid UTF-8 before passing the text to SQLite for JSON parsing.
#[derive(AsExpression, Debug)]
#[diesel(sql_type = Text)]
struct Input<'a>(&'a [u8]);

impl ToSql<Text, Sqlite> for Input<'_> {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        out.set_value(std::str::from_utf8(self.0)?);
        Ok(IsNull::No)
    }
}

#[test]
fn array_inserts_return_the_bind_error_then_keep_the_output_storage_type() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    for bytes in [b"\xff".as_slice(), br#"{"n":1}"#] {
        let value = || to_jsonb(Input(bytes));
        let text = || array_insert(json!([2]), "$[0]", value());
        let binary = || array_insert_binary(json!([2]), "$[0]", value());
        for (storage, result) in [
            (
                "text",
                diesel::select((
                    Fragment::<Text>::new("typeof(").expression(text(), ")"),
                    text(),
                ))
                .get_result::<(String, Value)>(&mut conn),
            ),
            (
                "blob",
                diesel::select((
                    Fragment::<Text>::new("typeof(").expression(binary(), ")"),
                    binary(),
                ))
                .get_result::<(String, Value)>(&mut conn),
            ),
        ] {
            if bytes == b"\xff" {
                assert!(
                    matches!(result, Err(SerializationError(cause)) if cause.is::<std::str::Utf8Error>())
                );
            } else {
                assert_eq!(result.unwrap(), (storage.to_owned(), json!([{"n":1}, 2])));
            }
        }
    }
}
