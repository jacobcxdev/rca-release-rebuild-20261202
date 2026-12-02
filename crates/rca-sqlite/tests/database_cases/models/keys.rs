//! Looks up and edits inventory bins by their complete keys.

use diesel::{
    prelude::*,
    result::Error::SerializationError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::Integer,
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::{Database, relational::key_in};
use rusqlite::Connection;

diesel::table! {
    shelves (id) {
        id -> Integer,
        label -> Text,
    }
}

diesel::table! {
    bins (shelf_id, position) {
        shelf_id -> Integer,
        position -> Integer,
        quantity -> Integer,
    }
}

diesel::joinable!(bins -> shelves(shelf_id));
diesel::allow_tables_to_appear_in_same_query!(shelves, bins);

#[derive(Identifiable, Queryable, Selectable)]
#[diesel(table_name = bins, primary_key(shelf_id, position))]
struct Bin {
    shelf_id: i32,
    position: i32,
    quantity: i32,
}

/// The scanner sends unsigned numbers; the inventory schema uses signed integers.
#[derive(Debug, diesel::expression::AsExpression)]
#[diesel(sql_type = Integer)]
struct ScannerNumber(u32);

impl ToSql<Integer, Sqlite> for ScannerNumber {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        out.set_value(i32::try_from(self.0)?);
        Ok(IsNull::No)
    }
}

fn inventory(dir: &tempfile::TempDir) -> (Database, Connection) {
    let path = dir.path().join("inventory.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE shelves(id INTEGER PRIMARY KEY, label TEXT NOT NULL);
             CREATE TABLE bins(shelf_id INTEGER NOT NULL REFERENCES shelves(id),
                               position INTEGER NOT NULL, quantity INTEGER NOT NULL,
                               PRIMARY KEY(shelf_id, position)) WITHOUT ROWID;
             INSERT INTO shelves VALUES (10,'lower'),(20,'upper'),(30,'empty');
             INSERT INTO bins VALUES (10,1,11),(10,2,12),(20,1,21),(20,2,22);",
        )
        .unwrap();
    (block_on(Database::open(path)).unwrap(), oracle)
}

#[test]
fn batch_edits_match_complete_bin_keys_and_leave_crossed_pairs_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = inventory(&dir);
    let selected = [(20, 2), (10, 1), (20, 2), (99, 1)];
    let found = block_on(db.read_with(move |conn| {
        let rows = bins::table
            .filter(key_in(bins::table, &selected))
            .order((bins::shelf_id, bins::position))
            .select(Bin::as_select())
            .load(conn)?;
        Ok(rows
            .into_iter()
            .map(|bin: Bin| {
                let (shelf, position) = bin.id();
                (*shelf, *position, bin.quantity)
            })
            .collect::<Vec<_>>())
    }))
    .unwrap();
    assert_eq!(found, [(10, 1, 11), (20, 2, 22)]);

    let counts = block_on(db.write(move |conn| {
        let empty = diesel::delete(bins::table.filter(key_in(bins::table, &[] as &[(i32, i32)])))
            .execute(conn)?;
        let changed = diesel::update(bins::table.filter(key_in(bins::table, &selected)))
            .set(bins::quantity.eq(50))
            .execute(conn)?;
        let removed = diesel::delete(bins::table.find((10, 1))).execute(conn)?;
        let missing = diesel::delete(bins::table.find((10, 99))).execute(conn)?;
        Ok::<_, diesel::result::Error>((empty, changed, removed, missing))
    }))
    .unwrap();
    assert_eq!(counts, (0, 2, 1, 0));
    block_on(db.close()).unwrap();

    let stored = oracle
        .prepare("SELECT shelf_id, position, quantity FROM bins ORDER BY shelf_id, position")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, i32>(1)?,
                row.get::<_, i32>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(stored, [(10, 2, 12), (20, 1, 21), (20, 2, 50)]);
}

#[test]
fn alternate_key_batches_match_external_names_as_complete_rows() {
    use diesel::{Connection as _, connection::SimpleConnection};
    use rca_sqlite::relational::row_in;

    diesel::table! {
        records (id) { id -> Integer, name -> Text, zone -> Text, owner -> Text, }
    }

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        "CREATE TABLE records(id INTEGER PRIMARY KEY, name TEXT NOT NULL,
          zone TEXT NOT NULL, owner TEXT NOT NULL, UNIQUE(name, zone, owner));
         INSERT INTO records VALUES
          (11,'r:1','west','ana'), (12,'r:1','east','ana'),
          (13,'r:1','west','ben'), (14,'r:2','west','ana');",
    )
    .unwrap();

    let mut lookup = |names: &[(&str, &str, &str)]| {
        let query = records::table
            .filter(row_in(
                (records::name, records::zone, records::owner),
                names,
            ))
            .select(records::id)
            .order(records::id);
        if names.len() > 1 {
            let rendered = diesel::debug_query::<Sqlite, _>(&query).to_string();
            let (sql, _) = rendered.split_once(" -- binds: ").unwrap();
            assert!(sql.contains(" IN (VALUES "));
            assert_eq!(sql.matches('?').count(), 3 * names.len());
        }
        query.load::<i32>(&mut conn).unwrap()
    };

    let present = ("r:1", "west", "ana");
    let absent = ("r:2", "east", "ben");
    // Membership per column would also match 12, 13, and 14.
    assert_eq!(lookup(&[present, absent, present]), [11]);
    assert_eq!(lookup(&[absent]), Vec::<i32>::new());
    assert_eq!(lookup(&[]), Vec::<i32>::new());

    let empty: &[(&str, &str, &str)] = &[];
    let matches = row_in((records::name, records::zone, records::owner), empty);
    let ordered = records::table
        .select(records::id)
        .order((matches, records::id.desc()))
        .load::<i32>(&mut conn)
        .unwrap();
    assert_eq!(ordered, [14, 13, 12, 11]);
}

#[test]
fn a_scanner_page_offset_is_checked_before_updating_matching_bins() {
    use rca_sqlite::relational::row_in;

    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = inventory(&dir);
    let increment = |page_start| {
        block_on(db.write(move |conn| {
            let scanned = [(10, 101), (20, 102)];
            let number = bins::position + ScannerNumber(page_start);
            diesel::update(bins::table.filter(row_in((bins::shelf_id, number), &scanned)))
                .set(bins::quantity.eq(bins::quantity + 1))
                .execute(conn)
        }))
    };

    assert_eq!(increment(100).unwrap(), 2);
    assert!(matches!(
        increment(u32::MAX),
        Err(rca_sqlite::WriteError::Rejected(SerializationError(cause)))
        if cause.is::<std::num::TryFromIntError>()
    ));
    block_on(db.close()).unwrap();
    let quantities = oracle
        .prepare("SELECT quantity FROM bins ORDER BY shelf_id, position")
        .unwrap()
        .query_map([], |row| row.get::<_, i32>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(quantities, [12, 12, 21, 23]);
}

#[test]
fn fixed_key_counts_reuse_prepared_statements_without_reusing_old_bindings() {
    use std::sync::{Arc, Mutex};

    use diesel::{Connection as _, connection::InstrumentationEvent};

    let dir = tempfile::tempdir().unwrap();
    let (db, _oracle) = inventory(&dir);
    let cached = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&cached);
    let answers = block_on(db.read_with(move |conn| {
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if let InstrumentationEvent::CacheQuery { sql, .. } = event
                && sql.contains("bins")
            {
                observed.lock().unwrap().push(sql.to_string());
            }
        });
        let mut answers = Vec::new();
        for keys in [&[][..], &[(20, 2)], &[(10, 1)], &[(20, 1), (10, 2)], &[]] {
            answers.push(
                bins::table
                    .filter(key_in(bins::table, keys))
                    .order(bins::quantity)
                    .select(bins::quantity)
                    .load::<i32>(conn)?,
            );
        }
        Ok(answers)
    }))
    .unwrap();
    assert_eq!(answers, [vec![], vec![22], vec![11], vec![12, 21], vec![]]);
    block_on(db.close()).unwrap();
    let queries = cached.lock().unwrap();
    assert_eq!(queries.len(), 2);
    assert!(queries.iter().all(|sql| !sql.contains("VALUES")));
}

#[test]
fn a_large_key_set_uses_one_statement_without_an_or_branch_per_key() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _oracle) = inventory(&dir);
    let mut keys: Vec<_> = (0..1_200).map(|shelf| (shelf, 99)).collect();
    keys.extend([(20, 1), (10, 2)]);
    let found = block_on(db.read_with(move |conn| {
        let predicate = key_in(bins::table, &keys);
        assert!(!format!("{predicate:?}").contains("1199"));
        let rows = bins::table
            .order((bins::shelf_id, bins::position))
            .select((bins::quantity, predicate))
            .load::<(i32, Option<bool>)>(conn)?;
        Ok(rows)
    }))
    .unwrap();
    assert_eq!(
        found,
        [
            (11, Some(false)),
            (12, Some(true)),
            (21, Some(true)),
            (22, Some(false))
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn nullable_keys_keep_sql_three_valued_logic_and_propagate_bind_errors() {
    // Ordinary rowid tables can contain NULL in a composite primary key.
    diesel::table! {
        labels (shelf, slot) {
            shelf -> Integer,
            slot -> Nullable<Text>,
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = inventory(&dir);
    oracle
        .execute_batch(
            "CREATE TABLE labels(shelf INTEGER NOT NULL, slot TEXT, PRIMARY KEY(shelf,slot));
         INSERT INTO labels VALUES(1,NULL), (2,'rear');",
        )
        .unwrap();
    let rows = block_on(db.read_with(|conn| {
        let keys = [(1, None::<&str>), (2, Some("rear"))];
        let absent = [(2, Some("front"))];
        let unknown = [(1, None::<&str>)];
        let empty: &[(i32, Option<&str>)] = &[];
        Ok(labels::table
            .order(labels::shelf)
            .select((
                key_in(labels::table, &keys),
                key_in(labels::table, &absent),
                key_in(labels::table, &unknown),
                key_in(labels::table, empty),
            ))
            .load::<(Option<bool>, Option<bool>, Option<bool>, Option<bool>)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        rows,
        [
            (None, Some(false), None, Some(false)),
            (Some(true), Some(false), Some(false), Some(false))
        ]
    );

    for multiple in [false, true] {
        let failed = block_on(db.write(move |conn| {
            let keys = [
                (ScannerNumber(2), Some("rear")),
                (ScannerNumber(u32::MAX), None),
            ];
            let selected = if multiple { &keys[..] } else { &keys[1..] };
            diesel::delete(labels::table.filter(key_in(labels::table, selected))).execute(conn)
        }));
        assert!(
            matches!(failed, Err(rca_sqlite::WriteError::Rejected(SerializationError(cause)))
            if cause.is::<std::num::TryFromIntError>())
        );
    }
    assert_eq!(
        oracle
            .query_row("SELECT count(*) FROM labels", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    block_on(db.close()).unwrap();
}

#[test]
fn shelf_keys_distinguish_an_empty_shelf_from_a_missing_row() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = inventory(&dir);
    let (joined, missing, empty) = block_on(db.read_with(|conn| {
        let joined = shelves::table
            .left_join(bins::table)
            .filter(shelves::id.eq_any([30, 10, 10, 99]))
            .order((shelves::id, bins::position))
            .select((shelves::id, (bins::shelf_id, bins::position).nullable()))
            .load::<(i32, Option<(i32, i32)>)>(conn)?;
        let missing = shelves::table
            .find(99)
            .select(shelves::label)
            .first::<String>(conn)
            .optional()?;
        let empty = shelves::table
            .filter(shelves::id.eq_any(Vec::<i32>::new()))
            .select(shelves::id)
            .load::<i32>(conn)?;
        Ok((joined, missing, empty))
    }))
    .unwrap();
    assert_eq!(
        joined,
        [(10, Some((10, 1))), (10, Some((10, 2))), (30, None)]
    );
    assert_eq!(missing, None);
    assert_eq!(empty, Vec::<i32>::new());

    let counts = block_on(db.write(|conn| {
        let updated = diesel::update(shelves::table.find(20))
            .set(shelves::label.eq("overflow"))
            .execute(conn)?;
        let deleted = diesel::delete(shelves::table.find(30)).execute(conn)?;
        Ok::<_, diesel::result::Error>((updated, deleted))
    }))
    .unwrap();
    assert_eq!(counts, (1, 1));
    block_on(db.close()).unwrap();
    let remaining = oracle
        .prepare("SELECT id, label FROM shelves ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        remaining,
        [(10, "lower".to_owned()), (20, "overflow".to_owned())]
    );
}
