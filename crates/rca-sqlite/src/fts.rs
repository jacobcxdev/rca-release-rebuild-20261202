//! Searches SQLite FTS5 indexes using Diesel columns and bound values.
//!
//! Declare the two hidden FTS5 columns in your Diesel schema: the cursor has
//! the table's SQL name and type `BigInt`; `rank` is `Nullable<Double>`.
//! Rank is absent outside a full-text search. Lower scores are better; add a
//! unique tie-breaker for deterministic order. Use an unqualified FTS table
//! declaration for a direct search. If a view or a common table expression
//! forwards a cursor, use [`Index::in_schema`] to name the database that owns
//! the index. SQLite resolves column positions in the search statement.
//!
//! ```
//! use rca_sqlite::diesel::{self, prelude::*};
//! use rca_sqlite::fts::{self, Pattern};
//!
//! diesel::table! {
//!     notes (rowid) {
//!         rowid -> BigInt,
//!         #[sql_name = "notes"]
//!         cursor -> BigInt,
//!         rank -> Nullable<Double>,
//!         title -> Text,
//!         body -> Text,
//!     }
//! }
//!
//! # fn search(conn: &mut SqliteConnection, input: &str) -> QueryResult<Vec<i64>> {
//! let index = fts::index(notes::cursor, notes::rank);
//! notes::table
//!     .filter(index.matches(Pattern::Phrase(input)))
//!     .filter(index.weighted([fts::weight(notes::title, 4.0)]))
//!     .select(notes::rowid)
//!     .order((notes::rank.asc(), notes::rowid.asc()))
//!     .load(conn)
//! # }
//! ```
//!
//! These expressions read the index; they do not populate or repair it.
//! Use [`crate::DatabaseBuilder::require_fts5`] to check the engine at open.

use std::{ffi::CStr, fmt, marker::PhantomData};

use diesel::{
    Column, Expression, ExpressionMethods, QueryResult,
    dsl::case_when,
    expression::{AppearsOnTable, AsExpression, SelectableExpression, ValidGrouping, is_aggregate},
    helper_types::{AsExprOf, IsNotNull},
    query_builder::{AstPass, QueryFragment, QueryId},
    query_source::{Alias, AliasSource, AliasedField},
    result::Error::QueryBuilderError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{BigInt, Double, Integer, IntoNullable, Nullable, Text},
    sqlite::Sqlite,
};

use crate::relational::Values;

#[cfg(test)]
mod tests;

/// Chooses how FTS5 interprets a bound search string.
///
/// Both forms reject embedded NUL on execution. Invalid expression syntax
/// remains a query error rather than broadening or disabling the filter.
#[derive(Clone, Copy, PartialEq, Eq, Hash, AsExpression)]
#[diesel(sql_type = Text)]
pub enum Pattern<'a> {
    /// Searches for consecutive tokens, quoting punctuation and query operators.
    ///
    /// Tokenisation still applies. A phrase is not exact SQL text equality.
    Phrase(&'a str),
    /// Interprets the supplied FTS5 grammar, including operators and column filters.
    Expression(&'a str),
}

impl fmt::Debug for Pattern<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Phrase(_) => "Phrase(..)",
            Self::Expression(_) => "Expression(..)",
        })
    }
}

impl ToSql<Text, Sqlite> for Pattern<'_> {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        let (Self::Phrase(text) | Self::Expression(text)) = self;
        if text.contains('\0') {
            return Err("FTS5 patterns cannot contain NUL".into());
        }
        match self {
            Self::Phrase(text) => out.set_value(format!("\"{}\"", text.replace('"', "\"\""))),
            Self::Expression(text) => out.set_value(*text),
        }
        Ok(IsNull::No)
    }
}

diesel::infix_operator!(Matches, " MATCH ", backend: Sqlite);

/// Restricts a full-text search to one text column, including an aliased column.
pub fn matches<C>(column: C, pattern: Pattern<'_>) -> Matches<C, AsExprOf<Pattern<'_>, Text>>
where
    C: Expression,
    C::SqlType: IntoNullable<Nullable = Nullable<Text>>,
{
    Matches::new(
        column,
        <Pattern as AsExpression<Text>>::as_expression(pattern),
    )
}

/// Holds the hidden cursor and rank columns of a declared FTS5 table or alias.
#[derive(Debug, Copy, Clone)]
pub struct Index<C, R, T, S = ()> {
    /// Hidden SQLite column consumed by FTS5 auxiliary functions.
    cursor: C,
    /// Hidden column used to select the ranking function for a query.
    rank: R,
    /// Physical table name, independent of any query alias.
    table: &'static CursorName,
    /// Physical database when the caller forwards the cursor.
    schema: S,
    /// Restricts supplied content columns to the cursor's table.
    owner: PhantomData<fn() -> T>,
}

/// Uses the FTS5 cursor and rank columns from the same Diesel table.
pub fn index<C, R>(cursor: C, rank: R) -> Index<C, R, C::Table>
where
    C: Column<SqlType = BigInt>,
    R: Column<Table = C::Table, SqlType = Nullable<Double>>,
{
    Index {
        cursor,
        rank,
        table: const {
            &CursorName {
                sql: C::NAME,
                contains_nul: CStr::from_bytes_until_nul(C::NAME.as_bytes()).is_ok(),
            }
        },
        schema: (),
        owner: PhantomData,
    }
}

impl<C, R, T> Index<C, R, T> {
    /// Looks up content positions and weights in the named SQLite database.
    ///
    /// If a view or common table expression forwards the cursor, name the
    /// database that owns the index. The index name must match the SQL name of
    /// the cursor column. This method does not change which rows the query reads.
    ///
    /// # Errors
    ///
    /// Returns an error if the database name contains NUL.
    pub fn in_schema(self, schema: &str) -> QueryResult<Index<C, R, T, &str>> {
        if schema.contains('\0') {
            return Err(QueryBuilderError(
                "FTS5 schema names cannot contain NUL".into(),
            ));
        }
        Ok(Index {
            cursor: self.cursor,
            rank: self.rank,
            table: self.table,
            schema,
            owner: PhantomData,
        })
    }
}

impl<C: Column, R: Column<Table = C::Table>, O> Index<C, R, C::Table, O> {
    /// Uses an alias for this table while retaining its physical column names.
    pub fn aliased<S>(
        self,
        alias: &Alias<S>,
    ) -> Index<AliasedField<S, C>, AliasedField<S, R>, C::Table, O>
    where
        S: AliasSource<Target = C::Table>,
    {
        Index {
            cursor: alias.field(self.cursor),
            rank: alias.field(self.rank),
            table: self.table,
            schema: self.schema,
            owner: PhantomData,
        }
    }
}

impl<C, R, T, S: Copy> Index<C, R, T, S>
where
    C: Copy + Expression<SqlType = BigInt>,
    R: Copy,
{
    /// Searches all indexed columns of this table.
    pub fn matches<'a>(&self, pattern: Pattern<'a>) -> Matches<C, AsExprOf<Pattern<'a>, Text>> {
        Matches::new(
            self.cursor,
            <Pattern as AsExpression<Text>>::as_expression(pattern),
        )
    }

    /// Configures BM25 weights for this search; omitted columns have weight one.
    ///
    /// Add this predicate alongside MATCH, then select or order by the hidden
    /// rank column. The query fails if you name a column twice, name a column
    /// the index does not have, or give a negative or non-finite weight.
    /// Non-empty weights also reject a cursor name containing NUL. The weights
    /// apply only to this query.
    pub fn weighted<const N: usize>(
        &self,
        weights: [Weight<T>; N],
    ) -> Matches<R, Ranking<N, S, C>> {
        Matches::new(
            self.rank,
            Ranking {
                table: self.table,
                schema: self.schema,
                weights: weights.map(|weight| (weight.name, weight.value)),
                cursor: PhantomData,
            },
        )
    }

    /// Marks matched phrases in the complete text of a named content column.
    ///
    /// Markers are inserted verbatim, not escaped HTML. Use NUL-free stored
    /// text: SQLite's auxiliary functions do not preserve text past NUL.
    /// An absent outer-joined row yields NULL without invoking the function.
    ///
    /// # Errors
    ///
    /// Returns an error for a marker containing NUL or a reserved FTS5 column.
    /// SQLite rejects a missing content column when it prepares the query.
    pub fn highlight<'a, F>(
        &self,
        _: F,
        start: &'a str,
        end: &'a str,
    ) -> QueryResult<Highlight<'a, C, S>>
    where
        F: Column<Table = T>,
        F::SqlType: IntoNullable<Nullable = Nullable<Text>>,
    {
        check_markers(&[start, end])?;
        Ok(case_when(
            self.cursor.is_not_null(),
            aux::highlight(
                self.cursor,
                Ordinal::content::<F>(self.table.sql, self.schema)?,
                start,
                end,
            ),
        ))
    }

    /// Marks a short passage and indicates omitted text with the supplied ellipsis.
    ///
    /// # Errors
    ///
    /// Returns an error for a token count outside 1–64 or a marker or ellipsis
    /// containing NUL. The same column and stored-text rules apply as for
    /// [`Self::highlight`].
    pub fn snippet<'a, F>(
        &self,
        _: F,
        start: &'a str,
        end: &'a str,
        ellipsis: &'a str,
        tokens: u8,
    ) -> QueryResult<Snippet<'a, C, S>>
    where
        F: Column<Table = T>,
        F::SqlType: IntoNullable<Nullable = Nullable<Text>>,
    {
        if !(1..=64).contains(&tokens) {
            return Err(QueryBuilderError(
                "FTS5 snippets require 1 to 64 tokens".into(),
            ));
        }
        check_markers(&[start, end, ellipsis])?;
        Ok(case_when(
            self.cursor.is_not_null(),
            aux::snippet(
                self.cursor,
                Ordinal::content::<F>(self.table.sql, self.schema)?,
                start,
                end,
                ellipsis,
                i32::from(tokens),
            ),
        ))
    }
}

/// Rejects markers which the native auxiliary functions would silently truncate.
fn check_markers(values: &[&str]) -> QueryResult<()> {
    if values.iter().any(|value| value.contains('\0')) {
        return Err(QueryBuilderError("FTS5 markers cannot contain NUL".into()));
    }
    Ok(())
}

/// Diesel expression returned by [`Index::highlight`].
pub type Highlight<'a, C, S = ()> =
    diesel::helper_types::case_when<IsNotNull<C>, aux::highlight<C, Ordinal<S>, &'a str, &'a str>>;

/// Diesel expression returned by [`Index::snippet`].
pub type Snippet<'a, C, S = ()> = diesel::helper_types::case_when<
    IsNotNull<C>,
    aux::snippet<C, Ordinal<S>, &'a str, &'a str, &'a str, i32>,
>;

/// Associates a BM25 weight with a column of one table.
#[derive(Clone, Copy, Debug)]
pub struct Weight<T> {
    /// Diesel's SQL name, which can differ from the Rust field name.
    name: &'static str,
    /// The bound weight passed to SQLite.
    value: f64,
    /// Prevents mixing fields from unrelated FTS tables.
    owner: PhantomData<fn() -> T>,
}

/// Weights matches in this content column when used with [`Index::weighted`].
///
/// A same-named column from a different table cannot weight this index:
///
/// ```compile_fail,E0308
/// use rca_sqlite::diesel;
/// use rca_sqlite::fts;
/// diesel::table! {
///     articles(rowid) {
///         rowid -> BigInt,
///         #[sql_name = "articles"]
///         cursor -> BigInt,
///         rank -> Nullable<Double>,
///         title -> Text,
///     }
/// }
/// diesel::table! { drafts(id) { id -> Integer, title -> Text, } }
/// let index = fts::index(articles::cursor, articles::rank);
/// let _ = index.weighted([fts::weight(drafts::title, 2.0)]);
/// ```
#[must_use]
pub fn weight<C>(_: C, value: f64) -> Weight<C::Table>
where
    C: Column,
    C::SqlType: IntoNullable<Nullable = Nullable<Text>>,
{
    Weight {
        name: C::NAME,
        value,
        owner: PhantomData,
    }
}

/// Looks up a physical FTS column position in the current statement's schema.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct Ordinal<S = ()>(&'static str, &'static str, S);

impl<S> Ordinal<S> {
    /// Excludes names SQLite reserves for the row identifier, rank, or cursor.
    fn content<F: Column>(table: &'static str, schema: S) -> QueryResult<Self> {
        let name = F::NAME;
        if name.eq_ignore_ascii_case("rank")
            || name.eq_ignore_ascii_case("rowid")
            || name.eq_ignore_ascii_case(table)
        {
            return Err(QueryBuilderError("expected an FTS5 content column".into()));
        }
        Ok(Self(table, name, schema))
    }
}

impl<S> QueryId for Ordinal<S> {
    // The final schema reference changes SQL text, so use a SQL-keyed statement.
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<S> Expression for Ordinal<S> {
    type SqlType = Integer;
}
impl<QS, S> AppearsOnTable<QS> for Ordinal<S> {}
impl<QS, S> SelectableExpression<QS> for Ordinal<S> {}
impl<GB, S> ValidGrouping<GB> for Ordinal<S> {
    type IsAggregate = is_aggregate::Never;
}

/// The optional second argument to the pragma table is a bound database name.
trait Origin {
    /// Returns the database that owns the index, or uses SQLite's name lookup.
    fn name(&self) -> Option<&str>;

    /// Adds the database argument only for a named origin.
    fn bind<'b>(&'b self, pass: &mut AstPass<'_, 'b, Sqlite>) {
        if let Some(schema) = self.name() {
            pass.push_sql(", ");
            pass.push_sqlite_text(schema);
        }
    }
}

impl Origin for () {
    fn name(&self) -> Option<&str> {
        None
    }
}

impl Origin for &str {
    fn name(&self) -> Option<&str> {
        Some(self)
    }
}

impl<S: Origin> QueryFragment<Sqlite> for Ordinal<S> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        // Qualify the function, not its argument: the caller may name a CTE
        // pragma_table_info or search a temporary FTS index.
        pass.push_sql("(SELECT cid FROM main.pragma_table_info(");
        pass.push_sqlite_text(self.0);
        self.2.bind(&mut pass);
        pass.push_sql(") WHERE name = ");
        pass.push_sqlite_text(self.1);
        // LIMIT has its own name scope, so an outer alias cannot supply a
        // missing column. SQLite checks the name but does not read an FTS row.
        pass.push_sql(" COLLATE NOCASE LIMIT 1 OR (SELECT ");
        pass.push_sqlite_identifier(self.1);
        pass.push_sql(" FROM ");
        if let Some(schema) = self.2.name() {
            pass.push_sqlite_identifier(schema);
            pass.push_sql(".");
        }
        pass.push_sqlite_identifier(self.0);
        if self.2.name().is_none() {
            // An ordinary CTE cannot supply an FTS5 table-valued function.
            // Refuse its columns rather than borrow the order of another index.
            pass.push_sql("()");
        }
        // These names can denote either a declared column or an implicit rowid.
        // USING accepts only the declared column, including on an empty index.
        if self.1.eq_ignore_ascii_case("oid") {
            pass.push_sql(" JOIN (SELECT 0 AS oid) USING (oid)");
        } else if self.1.eq_ignore_ascii_case("_rowid_") {
            pass.push_sql(" JOIN (SELECT 0 AS _rowid_) USING (_rowid_)");
        }
        pass.push_sql("))");
        Ok(())
    }
}

/// SQLite's pragma reads a bound table name as NUL-terminated text.
struct CursorName {
    /// The original Diesel identifier, also used to render auxiliary functions.
    sql: &'static str,
    /// Computed once for the declared column, not on each query execution.
    contains_nul: bool,
}

impl fmt::Debug for CursorName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.sql.fmt(f)
    }
}

impl ToSql<Text, Sqlite> for CursorName {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        if self.contains_nul {
            return Err("FTS5 cursor names cannot contain NUL".into());
        }
        out.set_value(self.sql);
        Ok(IsNull::No)
    }
}

/// Builds one BM25 configuration in the order of installed content columns.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Ranking<const N: usize, S = (), C = ()> {
    /// Unaliased table name for SQLite schema lookup.
    table: &'static CursorName,
    /// Named origins use a second bind, never schema text in the BM25 string.
    schema: S,
    /// Named overrides; unmentioned installed columns use SQLite's default.
    weights: [(&'static str, f64); N],
    /// Distinguishes the physical names embedded in unqualified statements.
    cursor: PhantomData<fn() -> C>,
}

impl<const N: usize, S, C> Ranking<N, S, C> {
    /// SQL integer literal for the fixed number of weights. No extra bind or query.
    const WEIGHT_COUNT: &'static str = {
        let digits = &const {
            let mut digits = [b' '; usize::MAX.ilog10() as usize + 1];
            let mut value = N;
            let mut end = digits.len();
            loop {
                end -= 1;
                digits[end] = b"0123456789"[value % 10];
                value /= 10;
                if value == 0 {
                    break digits;
                }
            }
        };
        match str::from_utf8(digits.trim_ascii_start()) {
            Ok(decimal) => decimal,
            Err(_) => panic!("decimal digits are ASCII"),
        }
    };
}

impl<const N: usize, S, C> Expression for Ranking<N, S, C> {
    type SqlType = Text;
}
impl<QS, const N: usize, S, C> AppearsOnTable<QS> for Ranking<N, S, C> {}
impl<QS, const N: usize, S, C> SelectableExpression<QS> for Ranking<N, S, C> {}
impl<GB, const N: usize, S, C> ValidGrouping<GB> for Ranking<N, S, C> {
    type IsAggregate = is_aggregate::Never;
}
impl<const N: usize, C: 'static> QueryId for Ranking<N, (), C> {
    type QueryId = Self;
}

impl<const N: usize, C> QueryId for Ranking<N, &str, C> {
    type QueryId = Ranking<N, &'static str>;
}

impl<const N: usize, S: Origin, C> QueryFragment<Sqlite> for Ranking<N, S, C> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        if N == 0 {
            pass.push_sql("'bm25()'");
            return Ok(());
        }
        let weights = self.weights.iter().enumerate().map(|(i, weight)| {
            let (name, value) = weight;
            if !value.is_finite()
                || *value < 0.0
                || self.weights[..i]
                    .iter()
                    .any(|(prior, _)| prior.eq_ignore_ascii_case(name))
            {
                return Err(QueryBuilderError(
                    "FTS5 weights must be finite, nonnegative, and unique per column".into(),
                ));
            }
            Ok(weight)
        });
        // Rank accepts a function call with numeric literal arguments. Only
        // SQLite-formatted numbers enter that string, never column names.
        pass.push_sql("(SELECT 'bm25(' || group_concat(printf('%!.26g', COALESCE(w.column2,1.0)), ',' ORDER BY p.cid) || ')' FROM main.pragma_table_info(");
        pass.push_bind_param::<Text, _>(self.table)?;
        self.schema.bind(&mut pass);
        // A derived table cannot hide a real index called w from the guard below.
        pass.push_sql(") p LEFT JOIN (");
        Values::<(Text, Double), _>::write_rows(weights, pass.reborrow())?;
        // If a declared column is missing, FTS5 rejects the NULL configuration.
        pass.push_sql(") w ON p.name = w.column1 COLLATE NOCASE HAVING count(w.column1) = ");
        pass.push_sql(Self::WEIGHT_COUNT);
        if self.schema.name().is_none() && !self.table.contains_nul {
            // Prepare checks that this is a physical index. The constant removes
            // the subquery before execution. Invalid names fail in the text bind.
            pass.push_sql(" AND (1 OR (SELECT 1 FROM ");
            pass.push_sqlite_identifier(self.table.sql);
            pass.push_sql("()))");
        }
        pass.push_sql(")");
        Ok(())
    }
}

/// Declares the nullable text returned by SQLite's built-in auxiliary functions.
mod aux {
    use super::{BigInt, Integer, Nullable, Text};

    #[diesel::declare_sql_function]
    extern "SQL" {
        fn highlight(cursor: BigInt, position: Integer, start: Text, end: Text) -> Nullable<Text>;
        fn snippet(
            cursor: BigInt,
            position: Integer,
            start: Text,
            end: Text,
            ellipsis: Text,
            tokens: Integer,
        ) -> Nullable<Text>;
    }
}
