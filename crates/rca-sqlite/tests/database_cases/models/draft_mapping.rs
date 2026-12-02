//! Checks how generated drafts preserve field mappings and composite keys.

use std::borrow::Cow;

use diesel::{connection::SimpleConnection, prelude::*};

diesel::table! {
    cards (code) {
        code -> Integer,
        title -> Text,
        note -> Text,
        marker -> Nullable<Text>,
        created -> Text,
        stamp -> Text,
    }
}

#[derive(Queryable, Selectable, Insertable, AsChangeset)]
#[diesel(table_name = cards)]
struct Details {
    note: String,
}

#[derive(Queryable, Selectable, rca_sqlite::Draft)]
#[draft(name = CardEdit, changeset)]
#[diesel(table_name = cards, primary_key(code), treat_none_as_default_value = false, treat_none_as_null = true)]
struct Card {
    code: i32,
    #[diesel(column_name = title, select_expression = cards::title, serialize_as = String, deserialize_as = String)]
    label: Cow<'static, str>,
    #[draft(default)]
    #[diesel(embed)]
    details: Details,
    #[diesel(treat_none_as_default_value = true, treat_none_as_null = false)]
    marker: Option<String>,
    #[diesel(skip_update)]
    created: String,
    #[diesel(skip_insertion)]
    stamp: String,
}

#[test]
fn generated_edits_preserve_the_column_and_write_direction() {
    use self::cards::dsl::*;

    let db = &mut SqliteConnection::establish(":memory:").unwrap();
    db.batch_execute(
        "CREATE TABLE cards(code INTEGER PRIMARY KEY, title TEXT NOT NULL,
         note TEXT NOT NULL DEFAULT 'no note', marker TEXT DEFAULT 'draft',
         created TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT 'new')",
    )
    .unwrap();

    let edit = |label: &'static str, text: &str| {
        CardEdit::from(Card {
            code: 7,
            label: label.into(),
            details: Details { note: text.into() },
            marker: None,
            created: text.into(),
            stamp: text.into(),
        })
    };
    let mut first = edit("First title", "created once");
    first.details = None;
    diesel::insert_into(cards)
        .values(first)
        .execute(db)
        .unwrap();

    let row = |db: &mut SqliteConnection| {
        cards
            .find(7)
            .select((title, note, marker, created, stamp))
            .first::<(String, String, Option<String>, String, String)>(db)
            .unwrap()
    };
    let expected = |label: &str, memo: &str, modified: &str| {
        (
            label.to_owned(),
            memo.to_owned(),
            Some("draft".to_owned()),
            "created once".to_owned(),
            modified.to_owned(),
        )
    };
    assert_eq!(row(db), expected("First title", "no note", "new"));

    let mut saved = cards
        .find(7)
        .select(Card::as_select())
        .first::<Card>(db)
        .unwrap();
    assert_eq!(saved.label, "First title");
    saved.label = "Second title".into();
    saved.details.note = "edited".into();
    saved.created = "ignore this update".into();
    saved.stamp = "edited".into();
    diesel::update(cards.find(7))
        .set(CardEdit::from(saved))
        .execute(db)
        .unwrap();
    assert_eq!(row(db), expected("Second title", "edited", "edited"));

    let mut last = edit("Last title", "edited again");
    last.details = None;
    diesel::update(cards.find(7)).set(last).execute(db).unwrap();
    assert_eq!(row(db), expected("Last title", "edited", "edited again"));
}

diesel::table! {
    editions (volume, number) {
        volume -> Integer,
        number -> Integer,
        title -> Text,
    }
}

#[derive(Queryable, Selectable, rca_sqlite::Draft)]
#[diesel(table_name = editions, primary_key(volume, number))]
#[draft(name = EditionDraft, changeset)]
struct Edition {
    #[draft(default)]
    volume: i32,
    #[draft(default)]
    number: i32,
    title: String,
}

#[test]
fn a_generated_draft_uses_both_key_defaults_and_upserts_only_that_edition() {
    use diesel::result::{DatabaseErrorKind, Error};
    use futures_executor::block_on;
    use rca_sqlite::{Database, WriteError};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("editions.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE editions(
                volume INTEGER NOT NULL DEFAULT 2, number INTEGER NOT NULL DEFAULT 7,
                title TEXT NOT NULL UNIQUE, PRIMARY KEY(volume, number)
             ) WITHOUT ROWID;
             INSERT INTO editions VALUES(2, 8, 'Spring'), (3, 7, 'Summer');",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();

    let saved = block_on(db.write(|conn| {
        diesel::insert_into(editions::table)
            .values(EditionDraft {
                volume: None,
                number: None,
                title: "First".into(),
            })
            .returning(Edition::as_returning())
            .get_result::<Edition>(conn)
    }))
    .unwrap();
    assert_eq!(
        (saved.volume, saved.number, saved.title.as_str()),
        (2, 7, "First")
    );

    let mut edit = EditionDraft::from(saved);
    assert_eq!((edit.volume, edit.number), (Some(2), Some(7)));
    edit.title = "Revised".into();
    let upsert = |conn: &mut SqliteConnection, draft: EditionDraft| {
        diesel::insert_into(editions::table)
            .values(&draft)
            .on_conflict((editions::volume, editions::number))
            .do_update()
            .set(&draft)
            .returning(Edition::as_returning())
            .get_result::<Edition>(conn)
    };
    let revised = block_on(db.write(move |conn| upsert(conn, edit))).unwrap();
    assert_eq!(
        (revised.volume, revised.number, revised.title.as_str()),
        (2, 7, "Revised")
    );

    // This key does not exist, but its title belongs to another edition.
    let mut crossed = EditionDraft::from(revised);
    crossed.volume = Some(3);
    crossed.number = Some(8);
    crossed.title = "Spring".into();
    let rejected = block_on(db.write(move |conn| upsert(conn, crossed)));
    assert!(matches!(
        rejected,
        Err(WriteError::Rejected(Error::DatabaseError(
            DatabaseErrorKind::UniqueViolation,
            _
        )))
    ));
    block_on(db.close()).unwrap();

    let mut query = oracle
        .prepare("SELECT volume, number, title FROM editions ORDER BY volume, number")
        .unwrap();
    let rows = query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<(i32, i32, String)>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (2, 7, "Revised".to_owned()),
            (2, 8, "Spring".to_owned()),
            (3, 7, "Summer".to_owned())
        ]
    );
}
