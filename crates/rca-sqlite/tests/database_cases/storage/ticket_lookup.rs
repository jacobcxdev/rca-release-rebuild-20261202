/// An application schema shared by the running example and its compiler checks.
mod ticket_model {
    use diesel::{
        deserialize::{self, FromSql, FromSqlRow},
        expression::AsExpression,
        query_builder::QueryId,
        serialize::{self, IsNull, Output, ToSql},
        sql_types::{SqlType, Text},
        sqlite::{Sqlite, SqliteType, SqliteValue},
    };

    /// Diesel accepts ticket IDs for this column. SQLite stores them as TEXT.
    #[derive(Debug, SqlType, QueryId)]
    #[diesel(sqlite_type(name = "Text"))]
    pub struct TicketText;

    /// Project IDs use the same SQLite storage but a different Diesel type.
    #[derive(Debug, SqlType, QueryId)]
    #[diesel(sqlite_type(name = "Text"))]
    pub struct ProjectText;

    diesel::table! {
        use diesel::sql_types::{Nullable, Text};
        use super::{ProjectText, TicketText};
        tickets (id) {
            id -> TicketText,
            project -> ProjectText,
            previous -> Nullable<TicketText>,
            phase -> Nullable<Text>,
        }
    }

    /// Ticket keys retain the stored spelling without normalising the text.
    #[derive(Debug, Clone, Hash, PartialEq, Eq, AsExpression, FromSqlRow)]
    #[diesel(sql_type = TicketText)]
    pub(crate) struct TicketId(pub(crate) String);

    /// Project IDs can filter the project column but cannot replace a ticket ID.
    #[derive(Debug, AsExpression)]
    #[diesel(sql_type = ProjectText)]
    pub(crate) struct ProjectId(pub(crate) String);

    impl ToSql<ProjectText, Sqlite> for ProjectId {
        fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
            out.set_value(self.0.as_str());
            Ok(IsNull::No)
        }
    }

    impl ToSql<TicketText, Sqlite> for TicketId {
        fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
            out.set_value(self.0.as_str());
            Ok(IsNull::No)
        }
    }

    impl FromSql<TicketText, Sqlite> for TicketId {
        fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
            if bytes.value_type() != Some(SqliteType::Text) {
                return Err("expected a text ticket ID".into());
            }
            <String as FromSql<Text, Sqlite>>::from_sql(bytes).map(Self)
        }
    }
}
