//! Composes trusted SQLite syntax with scoped Diesel expressions and bound data.

use std::{fmt, marker::PhantomData};

use diesel::{
    expression::{
        AppearsOnTable, Expression, SelectableExpression, TypedExpressionType, ValidGrouping,
        is_aggregate,
    },
    query_builder::{AstPass, QueryFragment, QueryId},
    result::QueryResult,
    serialize::ToSql,
    sql_types::{HasSqlType, SqlType},
    sqlite::Sqlite,
};

/// Composes a SQLite expression from trusted syntax, typed expressions, and bound values.
///
/// Prefer Diesel's ordinary expressions where available. Use this when some SQL
/// syntax is missing but its inputs still need Diesel's alias, table, or grouping
/// checks. Supply trusted syntax from your code and pass data through
/// [`bind`](Self::bind). Supply schema references through
/// [`expression`](Self::expression); Diesel quotes them for their actual alias.
///
/// You specify the result SQL type `ST`. Neither the type nor the spelling,
/// precedence, nullability, or grouping of the *raw syntax* is checked. Include
/// your own parentheses and separators. Do not put placeholder tokens in the
/// syntax: each bind emits its own. A fragment borrows or owns its inputs like
/// a normal Diesel query. Its `Debug` output hides both syntax and values;
/// Diesel's explicit `debug_query` does not conceal binds.
///
/// # Examples
///
/// ```rust
/// use rca_sqlite::diesel::{self, connection::SimpleConnection, prelude::*, sql_types::Integer};
/// use rca_sqlite::Fragment;
///
/// diesel::table! { counters (id) { id -> Integer, } }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut conn = SqliteConnection::establish(":memory:")?;
/// conn.batch_execute("CREATE TABLE counters(id INTEGER PRIMARY KEY); INSERT INTO counters VALUES(6)")?;
/// let counter = diesel::alias!(counters as counter);
/// let adjusted = Fragment::<Integer>::new("(")
///     .expression(counter.field(counters::id), " + ")
///     .bind::<Integer, _>(2, ")");
/// assert_eq!(counter.select(adjusted).get_result::<i32>(&mut conn)?, 8);
/// # Ok(()) }
/// ```
///
/// A typed column outside the query's source cannot be selected:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{self, prelude::*, sql_types::Integer};
/// use rca_sqlite::Fragment;
/// diesel::table! { counters (id) { id -> Integer, } }
/// diesel::table! { archives (id) { id -> Integer, } }
/// let foreign = Fragment::<Integer>::new("(").expression(archives::id, ")");
/// let _ = counters::table.select(foreign);
/// ```
///
/// Aggregate and ungrouped typed inputs cannot be mixed:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{self, dsl::count_star, prelude::*, sql_types::BigInt};
/// use rca_sqlite::Fragment;
/// diesel::table! { counters (id) { id -> Integer, } }
/// let mixed = Fragment::<BigInt>::new("").expression(count_star(), " + ").expression(counters::id, "");
/// let _ = counters::table.select(mixed);
/// ```
#[must_use]
pub struct Fragment<ST, Inputs = ()> {
    /// Previous fragment and the next expression or bound parameter.
    inputs: Inputs,
    /// Trusted syntax rendered after the inputs, or the opening text for an empty fragment.
    sql: &'static str,
    /// The SQL result promised by the caller, not a value stored by the fragment.
    result: PhantomData<fn() -> ST>,
}

impl<ST: TypedExpressionType> Fragment<ST> {
    /// Starts a fragment with trusted syntax, which may be empty.
    pub const fn new(sql: &'static str) -> Self {
        Self::with_inputs((), sql)
    }
}

impl<ST, Inputs> Fragment<ST, Inputs> {
    /// Pairs inputs with the syntax that follows them.
    const fn with_inputs(inputs: Inputs, sql: &'static str) -> Self {
        Self {
            inputs,
            sql,
            result: PhantomData,
        }
    }

    /// Appends a Diesel expression and the trusted syntax that follows it.
    pub fn expression<E: Expression>(
        self,
        expression: E,
        following: &'static str,
    ) -> Fragment<ST, (Self, E)> {
        Fragment::with_inputs((self, expression), following)
    }

    /// Appends one SQLite parameter and the trusted syntax that follows it.
    ///
    /// The value must support Diesel's storage type `B`. Its serializer supplies
    /// data to SQLite; neither its display text nor an expression supplied by
    /// its `AsExpression` implementation becomes SQL syntax.
    ///
    /// A column is an expression, not parameter data:
    ///
    /// ```compile_fail,E0277
    /// use rca_sqlite::diesel::{self, sql_types::Integer};
    /// use rca_sqlite::Fragment;
    /// diesel::table! { counters (id) { id -> Integer, } }
    /// let _ = Fragment::<Integer>::new("").bind::<Integer, _>(counters::id, "");
    /// ```
    pub fn bind<B, V>(
        self,
        value: V,
        following: &'static str,
    ) -> Fragment<ST, (Self, V, PhantomData<B>)>
    where
        B: SqlType + TypedExpressionType,
        V: ToSql<B, Sqlite>,
        Sqlite: HasSqlType<B>,
    {
        Fragment::with_inputs((self, value, PhantomData), following)
    }
}

impl<ST, Inputs> fmt::Debug for Fragment<ST, Inputs> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fragment").finish_non_exhaustive()
    }
}

impl<ST: TypedExpressionType, Inputs> Expression for Fragment<ST, Inputs> {
    type SqlType = ST;
}

impl<ST, Inputs> QueryId for Fragment<ST, Inputs> {
    // The same Rust type can hold different trusted SQL strings.
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<ST> QueryFragment<Sqlite> for Fragment<ST> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        pass.unsafe_to_cache_prepared();
        pass.push_sql(self.sql);
        Ok(())
    }
}

impl<ST: TypedExpressionType, QS> AppearsOnTable<QS> for Fragment<ST> {}
impl<ST: TypedExpressionType, QS> SelectableExpression<QS> for Fragment<ST> {}
impl<ST, GB> ValidGrouping<GB> for Fragment<ST> {
    type IsAggregate = is_aggregate::Never;
}

impl<ST, P: QueryFragment<Sqlite>, E: QueryFragment<Sqlite>> QueryFragment<Sqlite>
    for Fragment<ST, (P, E)>
{
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        let (prefix, expression) = &self.inputs;
        prefix.walk_ast(pass.reborrow())?;
        expression.walk_ast(pass.reborrow())?;
        pass.push_sql(self.sql);
        Ok(())
    }
}

impl<ST: TypedExpressionType, QS, P: AppearsOnTable<QS>, E: AppearsOnTable<QS>> AppearsOnTable<QS>
    for Fragment<ST, (P, E)>
{
}
impl<ST: TypedExpressionType, QS, P: SelectableExpression<QS>, E: SelectableExpression<QS>>
    SelectableExpression<QS> for Fragment<ST, (P, E)>
{
}
impl<ST, GB, P, E> ValidGrouping<GB> for Fragment<ST, (P, E)>
where
    (P, E): ValidGrouping<GB>,
{
    type IsAggregate = <(P, E) as ValidGrouping<GB>>::IsAggregate;
}

impl<ST, B, V, P> QueryFragment<Sqlite> for Fragment<ST, (P, V, PhantomData<B>)>
where
    P: QueryFragment<Sqlite>,
    Sqlite: HasSqlType<B>,
    V: ToSql<B, Sqlite>,
{
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        let (prefix, value, _) = &self.inputs;
        prefix.walk_ast(pass.reborrow())?;
        pass.push_bind_param::<B, _>(value)?;
        pass.push_sql(self.sql);
        Ok(())
    }
}

impl<ST: TypedExpressionType, QS, P: AppearsOnTable<QS>, V, B> AppearsOnTable<QS>
    for Fragment<ST, (P, V, PhantomData<B>)>
{
}
impl<ST: TypedExpressionType, QS, P: SelectableExpression<QS>, V, B> SelectableExpression<QS>
    for Fragment<ST, (P, V, PhantomData<B>)>
{
}
impl<ST, GB, P: ValidGrouping<GB>, V, B> ValidGrouping<GB>
    for Fragment<ST, (P, V, PhantomData<B>)>
{
    type IsAggregate = P::IsAggregate;
}
