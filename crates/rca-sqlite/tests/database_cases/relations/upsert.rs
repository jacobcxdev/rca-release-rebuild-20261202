//! Distinguishes conflict selection from update policy on a populated SQLite file.

use diesel::{
    dsl::sql,
    expression::expression_types::NotSelectable,
    prelude::*,
    result::Error as DieselError,
    sql_types::{Integer, Text},
    upsert::excluded,
};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection as Oracle;

diesel::table! {
    entries (id) {
        id -> Integer,
        tenant -> Integer,
        slug -> Text,
        live -> Bool,
        revision -> Integer,
        note -> Nullable<Text>,
    }
}

#[derive(Insertable)]
#[diesel(table_name = entries, treat_none_as_default_value = false)]
struct Entry<'a> {
    id: i32,
    tenant: i32,
    slug: &'a str,
    live: bool,
    revision: i32,
    note: Option<String>,
}

fn fixture() -> (tempfile::TempDir, Database, Oracle) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upsert.sqlite");
    let oracle = Oracle::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, slug TEXT NOT NULL,
                              live INTEGER NOT NULL, revision INTEGER NOT NULL, note TEXT DEFAULT 'new',
                              CONSTRAINT per_tenant UNIQUE (tenant,slug));
         CREATE UNIQUE INDEX live_slug ON entries(slug) WHERE live=1;
         CREATE TABLE child(id INTEGER PRIMARY KEY, entry INTEGER NOT NULL REFERENCES entries ON DELETE CASCADE);
         CREATE TABLE edits(event TEXT NOT NULL, entry INTEGER NOT NULL);
         INSERT INTO entries VALUES(7,1,'home',1,3,'old');
         INSERT INTO child VALUES(41,7);
         CREATE TRIGGER inserted AFTER INSERT ON entries BEGIN
             INSERT INTO edits VALUES('insert',NEW.id);
         END;
         CREATE TRIGGER updated AFTER UPDATE ON entries BEGIN
             INSERT INTO edits VALUES('update',NEW.id);
         END;",
    ).unwrap();
    (dir, block_on(Database::open(path)).unwrap(), oracle)
}

fn edits(oracle: &Oracle) -> Vec<(String, i32)> {
    oracle
        .prepare("SELECT event,entry FROM edits ORDER BY rowid")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn insert_from_an_unfiltered_select_keeps_existing_identity_on_conflict() {
    diesel::table! {
        incoming (id) {
            id -> Integer, tenant -> Integer, slug -> Text, live -> Bool,
            revision -> Integer, note -> Nullable<Text>,
        }
    }
    let (_dir, db, oracle) = fixture();
    oracle
        .execute_batch(
            "CREATE TABLE incoming AS SELECT * FROM entries WHERE 0;
         INSERT INTO incoming VALUES (80,1,'home',0,6,'updated'), (90,2,'away',0,9,'inserted');",
        )
        .unwrap();

    let count = block_on(db.write(|conn| {
        // A boxed, unfiltered SELECT lets Diesel add the WHERE that separates
        // a join's ON from this INSERT's ON CONFLICT in SQLite's grammar.
        let source = incoming::table
            .select(incoming::all_columns)
            .into_boxed::<diesel::sqlite::Sqlite>();
        diesel::insert_into(entries::table)
            .values(source)
            .into_columns(entries::all_columns)
            .on_conflict((entries::tenant, entries::slug))
            .do_update()
            .set((
                entries::revision.eq(excluded(entries::revision)),
                entries::note.eq(excluded(entries::note)),
            ))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(count, 2);
    let rows = oracle
        .prepare("SELECT id, live, revision, note FROM entries ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, i32>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (7, true, 6, "updated".to_owned()),
            (90, false, 9, "inserted".to_owned())
        ]
    );
    let child: i32 = oracle
        .query_row("SELECT entry FROM child WHERE id=41", [], |row| row.get(0))
        .unwrap();
    assert_eq!(child, 7);
    block_on(db.close()).unwrap();
}

#[test]
fn primary_and_composite_targets_keep_the_referenced_row() {
    let (_dir, db, oracle) = fixture();
    let answers = block_on(db.write(|conn| -> QueryResult<_> {
        let proposed = Entry {
            id: 7,
            tenant: 9,
            slug: "different",
            live: false,
            revision: 10,
            note: None,
        };
        let primary = diesel::insert_into(entries::table)
            .values(&proposed)
            .on_conflict(entries::id)
            .do_update()
            .set(entries::note.eq(excluded(entries::note)))
            .returning((entries::id, entries::tenant, entries::slug, entries::note))
            .get_result::<(i32, i32, String, Option<String>)>(conn)?;
        let alias = Entry {
            id: 80,
            tenant: 1,
            slug: "home",
            live: false,
            revision: 12,
            note: Some("restored".into()),
        };
        let alternate = diesel::insert_into(entries::table)
            .values(&alias)
            .on_conflict((entries::tenant, entries::slug))
            .do_update()
            .set(entries::note.eq(excluded(entries::note)))
            .returning(entries::id)
            .get_result::<i32>(conn)?;
        let skipped = diesel::insert_into(entries::table)
            .values(&alias)
            .on_conflict_do_nothing()
            .returning(entries::id)
            .get_result::<i32>(conn)
            .optional()?;
        Ok((primary, alternate, skipped))
    }))
    .unwrap();
    assert_eq!(answers, ((7, 1, "home".into(), None), 7, None));
    let stored: (i32, String) = oracle
        .query_row(
            "SELECT child.id,entries.note FROM child JOIN entries ON child.entry=entries.id",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(stored, (41, "restored".into()));
    assert_eq!(edits(&oracle), [("update".into(), 7), ("update".into(), 7)]);
    block_on(db.close()).unwrap();
}

/// Only the target fragment is raw: it must match the installed partial index.
fn current_slug(conn: &mut SqliteConnection, entry: &Entry<'_>) -> QueryResult<Option<i32>> {
    use diesel::query_dsl::methods::FilterDsl;
    diesel::insert_into(entries::table)
        .values(entry)
        .on_conflict(sql::<NotSelectable>("(slug) WHERE live=1"))
        .do_update()
        .set((
            entries::revision.eq(excluded(entries::revision)),
            entries::note.eq(excluded(entries::note)),
        ))
        .filter(entries::revision.lt(excluded(entries::revision)))
        .returning(entries::id)
        .get_result(conn)
        .optional()
}

#[test]
fn partial_index_selects_a_row_before_revision_permits_an_update() {
    let (_dir, db, oracle) = fixture();
    let answers = block_on(db.write(|conn| -> QueryResult<_> {
        let mut candidate = Entry {
            id: 18,
            tenant: 2,
            slug: "home",
            live: true,
            revision: 2,
            note: Some("older".into()),
        };
        let stale = current_slug(conn, &candidate)?;
        candidate.revision = 4;
        candidate.note = None;
        let updated = current_slug(conn, &candidate)?;
        candidate.live = false;
        candidate.note = Some("archive".into());
        let inserted = current_slug(conn, &candidate)?;
        Ok((stale, updated, inserted))
    }))
    .unwrap();
    assert_eq!(answers, (None, Some(7), Some(18)));
    let rows = oracle
        .prepare("SELECT id,revision,note FROM entries ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, i32>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(rows, [(7, 4, None), (18, 4, Some("archive".into()))]);
    assert_eq!(
        edits(&oracle),
        [("update".into(), 7), ("insert".into(), 18)]
    );
    block_on(db.close()).unwrap();
}

#[derive(QueryableByName)]
struct Returned {
    #[diesel(sql_type = Integer)]
    id: i32,
}

#[test]
fn sqlite_can_update_on_any_conflict_but_rejects_an_unindexed_target() {
    let (_dir, db, oracle) = fixture();
    // SQLite accepts an omitted target for DO UPDATE. Bind all inputs to a
    // fixed statement; this is not a claim that Diesel types the omitted target.
    for (key, owner, name) in [(7, 3, "another"), (90, 1, "home")] {
        let returned = block_on(db.write(move |conn| {
            diesel::sql_query(
                "INSERT INTO entries(id,tenant,slug,live,revision,note) VALUES(?,?,?,0,0,?)
             ON CONFLICT DO UPDATE SET note=excluded.note RETURNING id",
            )
            .bind::<Integer, _>(key)
            .bind::<Integer, _>(owner)
            .bind::<Text, _>(name)
            .bind::<Text, _>("changed")
            .get_result::<Returned>(conn)
        }))
        .unwrap();
        assert_eq!(returned.id, 7);
    }
    let rejected = block_on(db.write(|conn| {
        diesel::update(entries::table.find(7))
            .set(entries::note.eq("must roll back"))
            .execute(conn)?;
        let candidate = Entry {
            id: 23,
            tenant: 3,
            slug: "free",
            live: false,
            revision: 1,
            note: None,
        };
        diesel::insert_into(entries::table)
            .values(&candidate)
            .on_conflict(entries::revision)
            .do_nothing()
            .execute(conn)
    }));
    assert!(
        matches!(rejected, Err(WriteError::Rejected(DieselError::DatabaseError(_, cause)))
        if cause.message().contains("does not match any PRIMARY KEY or UNIQUE constraint"))
    );
    let note: String = oracle
        .query_row("SELECT note FROM entries WHERE id=7", [], |r| r.get(0))
        .unwrap();
    assert_eq!(note, "changed");
    assert_eq!(edits(&oracle), [("update".into(), 7), ("update".into(), 7)]);
    block_on(db.close()).unwrap();
}
