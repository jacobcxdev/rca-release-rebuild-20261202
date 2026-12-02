//! Builds bound modifiers for SQLite's date and time functions.

use std::borrow::Cow;

use diesel::{
    expression::AsExpression,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::Text,
    sqlite::Sqlite,
};

/// A bound SQLite calendar modifier, applied in SQL argument order.
///
/// Pass modifiers to a Diesel declaration of `date`, `datetime`, or `strftime`.
/// The argument is data, not SQL syntax. SQLite evaluates the calendar using
/// the expression's input; this type does not consult the host clock.
///
/// ```
/// use rca_sqlite::diesel::{self, prelude::*, sql_types::{Nullable, Text}};
/// use rca_sqlite::DateModifier;
///
/// #[diesel::declare_sql_function]
/// extern "SQL" {
///     #[sql_name = "date"]
///     fn shifted(input: Text, shift: Text, overflow: Text) -> Nullable<Text>;
/// }
///
/// # fn query(conn: &mut SqliteConnection) -> QueryResult<Option<String>> {
/// diesel::select(shifted("2024-01-31", DateModifier::months(1), DateModifier::FLOOR))
///     .get_result(conn)
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, AsExpression)]
#[diesel(sql_type = Text)]
pub struct DateModifier(Cow<'static, str>);

impl DateModifier {
    /// Clamps an ambiguous month or year shift to the earlier month's last day.
    ///
    /// Place this immediately after the shift. Requires SQLite 3.46.0 or later.
    pub const FLOOR: Self = Self(Cow::Borrowed("floor"));

    /// Resolves an ambiguous shift to the later date, SQLite's default.
    ///
    /// Place this immediately after the shift. Requires SQLite 3.46.0 or later.
    pub const CEILING: Self = Self(Cow::Borrowed("ceiling"));

    /// Moves the input date to midnight on the first day of its month.
    pub const START_OF_MONTH: Self = Self(Cow::Borrowed("start of month"));

    /// Includes fractional seconds in time, datetime, or Unix epoch output.
    ///
    /// Requires SQLite 3.42.0 or later. It does not add precision to stored data.
    pub const SUBSECOND: Self = Self(Cow::Borrowed("subsec"));

    /// Shifts by a signed number of calendar days.
    #[must_use]
    pub fn days(days: i32) -> Self {
        Self(format!("{days} days").into())
    }

    /// Shifts by a signed number of calendar months.
    #[must_use]
    pub fn months(months: i32) -> Self {
        Self(format!("{months} months").into())
    }

    /// Shifts by a signed number of calendar years.
    #[must_use]
    pub fn years(years: i32) -> Self {
        Self(format!("{years} years").into())
    }

    /// Advances to this weekday, or stays on it when already there.
    ///
    /// SQLite numbers Sunday zero through Saturday six. Other numbers return `None`.
    #[must_use]
    pub fn weekday(day: u8) -> Option<Self> {
        (day <= 6).then(|| Self(format!("weekday {day}").into()))
    }
}

impl ToSql<Text, Sqlite> for DateModifier {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(self.0.as_ref());
        Ok(IsNull::No)
    }
}
