//! Exercises private diagnostic boundaries and a caller-defined relation.

use std::ffi::{CString, NulError};

use diesel::{
    connection::SimpleConnection as _,
    prelude::*,
    query_builder::{AsQuery, AstPass, Query, QueryFragment, QueryId},
    query_source::{AppearsInFromClause, Once, QueryRelation},
    result::Error::QueryBuilderError,
    sql_types::{Integer, Text},
    sqlite::Sqlite,
};

use super::{cte, recursive};

diesel::view! { picked { label -> Text, } }

diesel::view! {
    colliding_scores {
        #[sql_name = "score"]
        first -> Integer,
        #[sql_name = "SCORE"]
        second -> Integer,
    }
}

diesel::view! {
    distinct_scores {
        #[sql_name = "Æ"]
        first -> Integer,
        #[sql_name = "æ"]
        second -> Integer,
    }
}

#[test]
fn ambiguous_cte_fields_cannot_read_or_write_the_first_value_twice() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE TABLE copied(value INTEGER NOT NULL)")
        .unwrap();
    let scores = || diesel::select((7_i32.into_sql::<Integer>(), 9_i32.into_sql::<Integer>()));

    // SQLite folds ASCII identifiers, not Unicode case pairs.
    let distinct = distinct_scores::view.select((distinct_scores::first, distinct_scores::second));
    assert_eq!(
        cte(distinct_scores::view, scores())
            .apply(distinct)
            .get_result::<(i32, i32)>(&mut conn)
            .unwrap(),
        (7, 9)
    );

    let ambiguous =
        colliding_scores::view.select((colliding_scores::first, colliding_scores::second));
    let read = cte(colliding_scores::view, scores())
        .apply(ambiguous)
        .get_result::<(i32, i32)>(&mut conn);
    let write = cte(colliding_scores::view, scores())
        .apply(diesel::sql_query(
            "INSERT INTO copied(value) SELECT SCORE FROM colliding_scores",
        ))
        .execute(&mut conn);
    let stored = diesel::dsl::sql::<Integer>("SELECT value FROM copied")
        .load::<i32>(&mut conn)
        .unwrap();

    assert!(
        matches!(read, Err(QueryBuilderError(_))),
        "ambiguous read: {read:?}; write: {write:?}; stored: {stored:?}"
    );
    assert!(
        matches!(write, Err(QueryBuilderError(_))),
        "ambiguous write: {write:?}"
    );
    assert_eq!(stored, Vec::<i32>::new());
}

#[test]
fn definition_diagnostics_hide_both_recursion_parameters() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    let first = "private first delivery";
    let second = "private next delivery";
    let seed = diesel::select((first.into_sql::<Text>(),));
    let step = picked::view
        .filter(picked::label.eq(first))
        .select((second.into_sql::<Text>(),));
    let definitions = recursive(picked::view, seed, step);

    for (diagnostic, label) in [
        (format!("{:?}", definitions.0), "Definition"),
        (format!("{:?}", definitions.0.source), "Recursive"),
    ] {
        assert!(diagnostic.contains(label));
        assert!(!diagnostic.contains(first));
        assert!(!diagnostic.contains(second));
    }

    let query = definitions.apply(picked::view.select(picked::label).order(picked::label));
    assert_eq!(query.load::<String>(&mut conn).unwrap(), [first, second]);
}

/// An application accepts a relation name from a report definition.
#[derive(Clone, Copy, Debug)]
struct ReportName<'a>(&'a str);

impl QueryId for ReportName<'_> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl QueryFragment<Sqlite> for ReportName<'_> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        // The SQLite preparation boundary cannot represent an embedded NUL.
        CString::new(self.0).map_err(|error| QueryBuilderError(Box::new(error)))?;
        pass.push_identifier(self.0)
    }
}

impl AppearsInFromClause<picked::view> for ReportName<'_> {
    type Count = Once;
}

impl SelectableExpression<ReportName<'_>> for picked::label {}

impl QuerySource for ReportName<'_> {
    type FromClause = Self;
    type DefaultSelection = (picked::label,);

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        (picked::label,)
    }
}

impl QueryRelation for ReportName<'_> {
    type AllColumns = (picked::label,);

    fn all_columns() -> Self::AllColumns {
        (picked::label,)
    }
}

/// A complete typed read uses the same checked name as a CTE declaration.
struct ReadReport<'a>(ReportName<'a>);

impl QueryId for ReadReport<'_> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl Query for ReadReport<'_> {
    type SqlType = (Text,);
}

impl QueryFragment<Sqlite> for ReadReport<'_> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        pass.push_sql("SELECT label FROM ");
        self.0.walk_ast(pass)
    }
}

impl<'a> AsQuery for ReportName<'a> {
    type SqlType = (Text,);
    type Query = ReadReport<'a>;

    fn as_query(self) -> Self::Query {
        ReadReport(self)
    }
}

#[test]
fn a_rejected_report_name_does_not_execute_the_consuming_write() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE TABLE queue(item TEXT); INSERT INTO queue VALUES('keep'),('send');")
        .unwrap();
    let source = || diesel::select(("send".into_sql::<Text>(),));
    let remove = || diesel::sql_query("DELETE FROM queue WHERE item IN (SELECT label FROM picked)");
    let remaining = |conn: &mut SqliteConnection| {
        diesel::dsl::sql::<Text>("SELECT item FROM queue ORDER BY item").load::<String>(conn)
    };

    let bad = cte(ReportName("picked\0archive"), source()).apply(remove());
    let error = bad.execute(&mut conn).unwrap_err();
    assert!(matches!(error, QueryBuilderError(cause)
        if cause.downcast_ref::<NulError>().is_some_and(|e| e.nul_position() == 6)));
    assert_eq!(remaining(&mut conn).unwrap(), ["keep", "send"]);

    let name = ReportName("picked");
    let selected = cte(name, source()).apply(name.as_query());
    assert_eq!(
        selected.load::<(String,)>(&mut conn).unwrap(),
        [("send".into(),)]
    );
    assert_eq!(
        cte(name, source())
            .apply(remove())
            .execute(&mut conn)
            .unwrap(),
        1
    );
    assert_eq!(remaining(&mut conn).unwrap(), ["keep"]);
}
