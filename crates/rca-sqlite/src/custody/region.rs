//! Records the main tables actually read while SQLite prepares a tracked statement.

use std::collections::BTreeSet;

use diesel::sqlite::AuthorizerContext;
use diesel::{RunQueryDsl, SqliteConnection, dsl::sql, sql_types::Text};

/// Bound both one prepare and the union of statements in one request.
const TABLE_LIMIT: usize = 32;

/// Main-file tables read by the request; an oversized union includes every table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ReadRegion(Option<BTreeSet<String>>);

impl ReadRegion {
    /// Whether any row in this table can affect a previous result.
    pub(crate) fn contains_table(&self, table: &str) -> bool {
        self.0
            .as_ref()
            .is_none_or(|tables| tables.iter().any(|name| name.eq_ignore_ascii_case(table)))
    }

    /// Keeps every statement's dependency; overflow can never suppress a refresh.
    pub(crate) fn union(&mut self, other: Self) {
        let (Some(tables), Some(incoming)) = (&mut self.0, other.0) else {
            self.0 = None;
            return;
        };
        for name in incoming {
            if tables.len() == TABLE_LIMIT && !tables.contains(&name) {
                self.0 = None;
                return;
            }
            tables.insert(name);
        }
    }

    /// Rejects a view, TEMP shadow, attached namesake, virtual, or shadow table.
    pub(super) fn ordinary_main_tables(&self, conn: &mut SqliteConnection) -> bool {
        self.0.as_ref().is_some_and(|tables| {
            tables.iter().all(|name| {
                // SQLite filters by the quoted name. The first three columns
                // are schema, name, and type; only one ordinary main table qualifies.
                let pragma = format!("PRAGMA table_list({})", crate::projection::quote(name));
                sql::<(Text, Text, Text)>(&pragma)
                    .load::<(String, String, String)>(conn)
                    .is_ok_and(|rows| {
                        matches!(rows.as_slice(), [(schema, _, kind)] if schema == "main" && kind == "table")
                    })
            })
        })
    }
}

/// Evidence from one real, synchronous prepare, never from an EXPLAIN or SQL parse.
#[derive(Default)]
pub(super) struct Capture {
    /// Whether SQLite called the authoriser during this read.
    called: bool,
    /// Sticky for the duration of this statement.
    unknown: bool,
    /// SQLite reports base-table reads even when a predicate excludes every row.
    tables: BTreeSet<String>,
}

impl Capture {
    /// Returns false if the action might change connection state and future reads cannot be trusted.
    pub(super) fn observe(&mut self, action: AuthorizerContext<'_>) -> bool {
        if !self.called {
            // A fresh SELECT announces itself before resolving its inputs. A
            // partial callback sequence cannot certify a read, even if it later
            // contains a SELECT from a nested expression.
            self.unknown = !matches!(action, AuthorizerContext::Select(_));
            self.called = true;
        }
        match action {
            AuthorizerContext::Select(select) if select.accessor.is_none() => {}
            // SQLite omits the schema for its synthetic empty-column read
            // (for example, COUNT(*)). The table_list check then rules out
            // TEMP objects and ambiguous names.
            AuthorizerContext::Read(read)
                if read.accessor.is_none() && matches!(read.database, Some("main") | None) =>
            {
                if let Some(table) = read.table.filter(|name| !name.is_empty()) {
                    let name = table.to_ascii_lowercase();
                    if name.starts_with("sqlite_")
                        || (self.tables.len() == TABLE_LIMIT && !self.tables.contains(&name))
                    {
                        self.unknown = true;
                    } else {
                        self.tables.insert(name);
                    }
                } else {
                    self.unknown = true;
                }
            }
            AuthorizerContext::Read(_)
            | AuthorizerContext::Select(_)
            | AuthorizerContext::Recursive(_) => self.unknown = true,
            // Only a pristine reader with continuous custody reaches this
            // recorder. No application routine can replace these aggregates.
            AuthorizerContext::Function(function) => {
                if function.accessor.is_none()
                    && matches!(
                        function.function,
                        Some("avg" | "count" | "max" | "min" | "sum" | "total")
                    )
                {
                    return true;
                }
                self.unknown = true;
                return function.function.is_some_and(|name| {
                    matches!(
                        name,
                        "abs"
                            | "avg"
                            | "coalesce"
                            | "count"
                            | "length"
                            | "max"
                            | "min"
                            | "sum"
                            | "total"
                            | "typeof"
                    )
                });
            }
            // A typed result does not guarantee read-only SQL: PRAGMA, ATTACH,
            // DDL, etc. still execute normally but this reader loses custody.
            _ => return false,
        }
        true
    }

    /// Returns the tables from a fresh prepare if it read at least one and all reads were recognised.
    pub(super) fn finish(self) -> Option<ReadRegion> {
        (!self.unknown && !self.tables.is_empty()).then_some(ReadRegion(Some(self.tables)))
    }

    /// Distinguishes a cache hit from an opaque or constant-only fresh prepare.
    pub(super) fn untouched(&self) -> bool {
        !self.called
    }
}
