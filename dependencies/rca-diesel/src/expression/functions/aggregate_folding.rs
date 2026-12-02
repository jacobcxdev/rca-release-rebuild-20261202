// Modified for Rust Composable Architecture; see UPSTREAM.md.

#[cfg(doc)]
use super::aggregate_expressions::{AggregateExpressionMethods, WindowExpressionMethods};
use crate::expression::functions::declare_sql_function;
use crate::sql_types::Foldable;

#[declare_sql_function]
extern "SQL" {
    /// Represents a SQL `SUM` function. This function can only take types which are
    /// Foldable.
    ///
    /// ## Window Function Usage
    ///
    /// This function can be used as window function. See [`WindowExpressionMethods`] for details
    ///
    /// ## Aggregate Function Expression
    ///
    /// This function can be used as aggregate expression. See [`AggregateExpressionMethods`] for details.
    ///
    /// # Examples
    ///
    /// ## Normal function usage
    ///
    /// ```rust
    /// # include!("../../doctest_setup.rs");
    /// # use diesel::dsl::*;
    /// #
    /// # fn main() {
    /// #     use schema::animals::dsl::*;
    /// #     let connection = &mut establish_connection();
    /// assert_eq!(Ok(Some(12i64)), animals.select(sum(legs)).first(connection));
    /// # }
    /// ```
    ///
    /// ## Window function
    ///
    /// ```rust
    /// # include!("../../doctest_setup.rs");
    /// # use diesel::dsl::*;
    /// #
    /// # // Reading the query result requires reading memory allocated by the
    /// # // native sqlite library, which miri cannot track provenance for.
    /// # #[cfg(miri)]
    /// # fn main() {}
    /// # #[cfg(not(miri))]
    /// # fn main() {
    /// #     use schema::animals::dsl::*;
    /// #     let connection = &mut establish_connection();
    /// let res = animals
    ///     .select((name, sum(legs).partition_by(id))).order(id)
    ///     .load::<(Option<String>, Option<i64>)>(connection);
    ///
    /// assert_eq!(
    ///     Ok(vec![(Some("Jack".into()), Some(4)), (None, Some(8))]),
    ///     res
    /// );
    /// # }
    /// ```
    ///
    /// ## Aggregate function expression
    ///
    /// ```rust
    /// # include!("../../doctest_setup.rs");
    /// # use diesel::dsl::*;
    /// #
    /// # fn main() {
    /// #     use schema::animals::dsl::*;
    /// #     let connection = &mut establish_connection();
    /// #     #[cfg(not(any(feature = "mysql", feature = "mariadb")))]
    /// assert_eq!(
    ///     Ok(Some(4i64)),
    ///     animals
    ///         .select(sum(legs).aggregate_filter(legs.lt(8)))
    ///         .first(connection)
    /// );
    /// # }
    /// ```
    #[aggregate]
    #[window]
    fn sum<ST: Foldable>(expr: ST) -> ST::Sum;

    /// Represents a SQL `AVG` function. This function can only take types which are
    /// Foldable.
    ///
    /// ## Window Function Usage
    ///
    /// This function can be used as window function. See [`WindowExpressionMethods`] for details
    ///
    /// ## Aggregate Function Expression
    ///
    /// This function can be used as aggregate expression. See [`AggregateExpressionMethods`] for details.
    ///
    /// # Examples
    ///
    /// ## SQLite examples
    ///
    /// Cast an integer input to `Double` to load its mean as `Option<f64>`.
    /// An empty group has no mean.
    ///
    /// ```rust
    /// # include!("../../doctest_setup.rs");
    /// # use diesel::dsl::avg;
    /// # fn main() -> QueryResult<()> {
    /// #     use schema::animals::dsl::*;
    /// #     let conn = &mut establish_connection();
    /// let mean = avg(legs.cast::<Double>());
    /// assert_eq!(animals.select(mean).first::<Option<f64>>(conn)?, Some(6.0));
    ///
    /// let per_animal = animals
    ///     .select(avg(legs.cast::<Double>()).partition_by(id))
    ///     .order(id)
    ///     .load::<Option<f64>>(conn)?;
    /// assert_eq!(per_animal, vec![Some(4.0), Some(8.0)]);
    ///
    /// let filtered = avg(legs.cast::<Double>()).aggregate_filter(legs.lt(8));
    /// assert_eq!(animals.select(filtered).first::<Option<f64>>(conn)?, Some(4.0));
    /// #     Ok(())
    /// # }
    /// ```
    #[aggregate]
    #[window]
    fn avg<ST: Foldable>(expr: ST) -> ST::Avg;
}
