//! Identifies provisional row changes from native update events, not caller-provided keys.
use super::{Changes, Scope, WriterPolicy};
use diesel::{
    QueryableByName, RunQueryDsl, SqliteConnection, sql_query,
    sql_types::{Integer, Text},
    sqlite::{AuthorizerContext as A, SqliteChangeEvent, SqliteChangeOp},
};

#[cfg(test)]
mod tests;

/// Retains inspected table shapes between checks of the writer's data version.
#[derive(Default)]
pub(super) struct Shapes {
    /// Two entries let updates alternate between two tables without another schema query.
    rows: [Option<Columns>; 2],
    /// Counts scalar transactions since confirmation. The limit is below a full 32-bit version cycle.
    unchecked: u16,
}
/// Columns of a plain table whose integer primary key identifies a physical row.
struct Columns {
    /// Lowercase table name in the main database.
    table: String,
    /// Lowercase name of the integer primary key used to select the row.
    key: String,
    /// Lowercase names of ordinary columns that an update can assign without changing the key.
    stored: Vec<String>,
}

/// Fields from `PRAGMA table_list` that distinguish ordinary rowid tables.
#[derive(QueryableByName)]
struct Kind {
    /// Object type. Only `table` qualifies for row tracking.
    #[diesel(sql_type=Text,column_name="type")]
    kind: String,
    /// Nonzero for a table declared with `WITHOUT ROWID`.
    #[diesel(sql_type=Integer)]
    wr: i32,
}
/// One text column from an index list or table definition query.
#[derive(QueryableByName)]
struct Named {
    /// Holds the index name for an index query or the SQL text for a table definition.
    #[diesel(sql_type=Text)]
    name: String,
}

/// Reads the table definition under the write lock and rejects unsupported tables.
fn inspect(c: &mut SqliteConnection, name: &str) -> Option<Columns> {
    if name.starts_with("sqlite_") {
        return None;
    }
    let quote = format!("\"{}\"", name.replace('"', "\"\""));
    let k = sql_query(format!("PRAGMA main.table_list({quote})"))
        .get_result::<Kind>(c)
        .ok()?;
    if k.kind != "table" || k.wr != 0 {
        return None;
    }
    if !sql_query(format!("PRAGMA main.index_list({quote})"))
        .load::<Named>(c)
        .ok()?
        .is_empty()
    {
        return None;
    }
    let ddl = sql_query(
        "SELECT sql AS name FROM main.sqlite_schema WHERE type='table' AND name=? COLLATE NOCASE",
    )
    .bind::<Text, _>(name)
    .get_result::<Named>(c)
    .ok()?
    .name;
    plain_table(&ddl, name)
}

/// Accepts an integer primary key and ordinary stored columns with optional `NOT NULL`.
///
/// A check constraint or collation can hide a BLOB write even without an index.
/// A uniqueness conflict policy can remove another row without an update event.
fn plain_table(ddl: &str, table: &str) -> Option<Columns> {
    /// Normalises a simple ASCII identifier with or without double quotes.
    fn name(s: &str) -> Option<String> {
        let s = s
            .strip_prefix('"')
            .and_then(|r| r.strip_suffix('"'))
            .unwrap_or(s);
        (!s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'))
            .then(|| s.to_ascii_lowercase())
    }
    let lower = ddl.to_ascii_lowercase();
    let (head, cols) = lower.trim().strip_suffix(')')?.split_once('(')?;
    let header: Vec<_> = head.split_ascii_whitespace().collect();
    if !matches!(header.as_slice(),["create","table",t] if name(t).as_deref()==Some(table)) {
        return None;
    }
    let mut key = None;
    let mut stored = Vec::new();
    for field in cols.split(',') {
        let words: Vec<_> = field.split_ascii_whitespace().collect();
        match words.as_slice() {
            // SQLite permits only one primary key. A table-level key does not match this form.
            [id, "integer", "primary", "key"]
            | [id, "integer", "primary", "key", "not", "null"] => {
                key = Some(name(id)?);
            }
            [id, "integer" | "blob" | "text" | "real"]
            | [id, "integer" | "blob" | "text" | "real", "not", "null"] => stored.push(name(id)?),
            _ => return None,
        }
    }
    Some(Columns {
        table: table.into(),
        key: key?,
        stored,
    })
}

/// Collects the authoriser and update-hook events for one statement before commit.
#[derive(Default)]
pub(super) struct Observation {
    /// Common table named by the direct read and update actions.
    table: Option<String>,
    /// Column that the statement assigns, as reported by the authoriser.
    assignment: Option<String>,
    /// Column that the statement reads. It must match the table's integer primary key.
    predicate: Option<String>,
    /// Physical row identifier from the update hook.
    row: Option<i64>,
    /// An unexpected event disqualifies this observation from row tracking.
    unknown: bool,
}
impl Observation {
    /// Records the first table name and requires subsequent names to match it.
    fn same_table(&mut self, name: Option<&str>) -> bool {
        let Some(name) = name else { return false };
        if let Some(table) = &self.table {
            return table.eq_ignore_ascii_case(name);
        }
        self.table = Some(name.to_ascii_lowercase());
        true
    }
    /// Records one direct assignment and one read.
    pub(super) fn authorise(&mut self, action: A<'_>) {
        match action {
            A::Update(x)
                if x.database == Some("main")
                    && x.accessor.is_none()
                    && self.assignment.is_none()
                    && self.same_table(x.table) =>
            {
                self.assignment = x.column.map(str::to_ascii_lowercase);
                self.unknown |= self.assignment.is_none();
            }
            A::Read(x)
                if x.database == Some("main")
                    && x.accessor.is_none()
                    && self.predicate.is_none()
                    && self.same_table(x.table) =>
            {
                self.predicate = x.column.map(str::to_ascii_lowercase);
                self.unknown |= self.predicate.is_none();
            }
            _ => self.unknown = true,
        }
    }
    /// Accepts a single physical update to the same table before the commit.
    pub(super) fn changed(&mut self, ev: SqliteChangeEvent<'_>) {
        if ev.db_name == "main"
            && ev.op == SqliteChangeOp::Update
            && self.row.is_none()
            && self
                .table
                .as_ref()
                .is_some_and(|n| n.eq_ignore_ascii_case(ev.table_name))
        {
            self.row = Some(ev.rowid);
        } else {
            self.unknown = true;
        }
    }
}
impl WriterPolicy {
    /// Keeps the original schema eligible only while this writer reports its initial data version.
    pub(crate) fn confirm_version(&mut self, seen: Option<i64>) {
        if self.origin.is_some() && self.origin == seen {
            self.scalar.unchecked = 0;
        } else {
            self.origin = None;
            self.retire_reader();
        }
    }
    /// Starts observation only after a direct begin and within the version-check limit.
    pub(crate) fn start_scalar(&mut self) {
        let mut scope = self.scope.lock().expect("writer policy lock poisoned");
        if !matches!(*scope, Scope::SawBegin) || self.scalar.unchecked == u16::MAX {
            self.origin = None;
        }
        *scope = if self.origin.is_some() {
            self.scalar.unchecked += 1;
            Scope::Scalar(Observation::default())
        } else {
            Scope::Idle
        };
    }
    /// Matches the statement and its row count against the table shape before commit.
    pub(crate) fn check_scalar(&mut self, conn: &mut SqliteConnection, count: usize) {
        let state = std::mem::take(&mut *self.scope.lock().expect("writer policy lock poisoned"));
        let (Scope::Scalar(s), Some(origin)) = (state, self.origin) else {
            return;
        };
        if s.unknown || count != 1 {
            self.origin = None;
            return;
        }
        let (Some(table), Some(assignment), Some(read), Some(id)) =
            (s.table, s.assignment, s.predicate, s.row)
        else {
            self.origin = None;
            return;
        };
        // First use inspects the schema under the existing write lock. A warm
        // use does not issue SQL: the still-tentative result carries its origin
        // through the outer commit to the reader's independent confirmation.
        let shape =
            if let Some(shape) = self.scalar.rows.iter().flatten().find(|c| c.table == table) {
                shape
            } else {
                let Some(shape) = inspect(conn, &table) else {
                    self.origin = None;
                    return;
                };
                self.scalar.rows.rotate_right(1);
                self.scalar.rows[0].insert(shape)
            };
        if shape.key == read && shape.stored.contains(&assignment) {
            *self.scope.lock().expect("writer policy lock poisoned") = Scope::Pending {
                table,
                id,
                origin,
                commit: false,
            };
        } else {
            self.origin = None;
        }
    }
    /// Returns the provisional row after a successful, observed commit. Otherwise, all queries need a refresh.
    pub(crate) fn finish_scalar(&mut self, success: bool) -> Changes {
        let state = std::mem::take(&mut *self.scope.lock().expect("writer policy lock poisoned"));
        if let Scope::Pending {
            table,
            id,
            origin,
            commit: true,
        } = state
            && success
        {
            return Changes::PendingUpdate { table, id, origin };
        }
        self.origin = None;
        self.retire_reader();
        Changes::All
    }
}
