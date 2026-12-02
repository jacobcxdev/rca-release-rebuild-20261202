//! Checks the schema and version limits on tentative row updates.

use super::{Kind, Named, Observation, Scope, WriterPolicy, inspect, plain_table};
use diesel::{
    Connection, QueryableByName, RunQueryDsl, SqliteConnection,
    connection::SimpleConnection,
    result::{Error as DieselError, UnexpectedNullError},
    sql_query,
    sqlite::{AuthorizerContext, AuthorizerDecision, Sqlite},
};

#[test]
fn schema_inspection_accepts_quoted_plain_columns_but_not_other_row_shapes() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        r#"CREATE TABLE "line_items" ("row_id" INTEGER PRIMARY KEY NOT NULL, "unit_price" REAL);
           CREATE VIEW listing AS SELECT * FROM line_items;
           CREATE TABLE keyed(id INTEGER PRIMARY KEY) WITHOUT ROWID;
           CREATE TABLE composite(id INTEGER, site INTEGER, PRIMARY KEY(id, site));
           CREATE TABLE checked(id INTEGER PRIMARY KEY, total INTEGER CHECK(total>0));
           CREATE TABLE strict_item(id INTEGER PRIMARY KEY, total INTEGER) STRICT;
           CREATE TABLE unkeyed(total INTEGER);
           CREATE TABLE [bracketed](id INTEGER PRIMARY KEY);
           CREATE TABLE ""(id INTEGER PRIMARY KEY);
           CREATE TABLE no_simple_key("item-id" INTEGER PRIMARY KEY);
           CREATE TABLE no_simple_field(id INTEGER PRIMARY KEY, "price-in-cents" INTEGER);"#,
    )
    .unwrap();
    let columns = inspect(&mut conn, "line_items").unwrap();
    assert_eq!(columns.table, "line_items");
    assert_eq!(columns.key, "row_id");
    assert_eq!(columns.stored, ["unit_price"]);
    for name in [
        "sqlite_schema",
        "listing",
        "keyed",
        "composite",
        "checked",
        "strict_item",
        "unkeyed",
        "bracketed",
        "",
        "no_simple_key",
        "no_simple_field",
        "absent",
    ] {
        assert!(inspect(&mut conn, name).is_none(), "{name:?}");
    }
}

#[test]
fn a_null_metadata_value_cannot_supply_a_table_shape() {
    fn rejects_null<T: QueryableByName<Sqlite> + 'static>(conn: &mut SqliteConnection, sql: &str) {
        let Err(DieselError::DeserializationError(cause)) = sql_query(sql).get_result::<T>(conn)
        else {
            panic!("expected a metadata decoding error: {sql}");
        };
        assert!(cause.is::<UnexpectedNullError>(), "{sql}: {cause}");
    }
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    // Test the decoder, not the normal contents of SQLite's catalogue.
    rejects_null::<Kind>(&mut conn, "SELECT NULL AS type, 0 AS wr");
    rejects_null::<Kind>(&mut conn, "SELECT 'table' AS type, NULL AS wr");
    rejects_null::<Named>(&mut conn, "SELECT NULL AS name");
}

#[test]
fn a_definition_without_an_opening_delimiter_has_no_key() {
    assert!(plain_table("CREATE TABLE items id INTEGER PRIMARY KEY)", "items").is_none());
}

#[test]
fn a_missing_callback_table_is_neither_a_new_name_nor_a_matching_name() {
    // Diesel supplies an optional table name. Absence does not establish identity.
    let mut observation = Observation::default();
    assert!(!observation.same_table(None));
    assert!(observation.same_table(Some("items")));
    assert!(!observation.same_table(None));
    assert!(observation.same_table(Some("ITEMS")));
}

#[test]
fn unreadable_schema_evidence_never_qualifies_a_table() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER)")
        .unwrap();
    assert!(inspect(&mut conn, "items").is_some());
    for deny_index_list in [true, false] {
        conn.on_authorize(move |action| match action {
            AuthorizerContext::Pragma(p) if deny_index_list && p.name == Some("index_list") => {
                AuthorizerDecision::Deny
            }
            AuthorizerContext::Read(r) if !deny_index_list && r.column == Some("sql") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        assert!(inspect(&mut conn, "items").is_none());
    }
}

#[test]
fn the_last_unchecked_transaction_requires_a_matching_version_before_the_next() {
    for confirm in [false, true] {
        let mut policy = WriterPolicy {
            origin: Some(7),
            ..WriterPolicy::default()
        };
        // Start one transaction before the boundary, without 65,534 identical writes.
        policy.scalar.unchecked = u16::MAX - 1;
        *policy.scope.lock().unwrap() = Scope::SawBegin;
        policy.start_scalar();
        assert!(matches!(*policy.scope.lock().unwrap(), Scope::Scalar(_)));
        if confirm {
            policy.confirm_version(Some(7));
        }
        *policy.scope.lock().unwrap() = Scope::SawBegin;
        policy.start_scalar();
        assert_eq!(
            matches!(*policy.scope.lock().unwrap(), Scope::Scalar(_)),
            confirm
        );
        assert_eq!(policy.origin, confirm.then_some(7));
    }
}
