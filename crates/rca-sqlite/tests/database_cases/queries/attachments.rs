//! Reads installed UTC text and large attachments without loading payloads into the live list.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use diesel::{
    prelude::*,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, QueryState, ReadResult, Request};
use rusqlite::Connection;

diesel::table! {
    attachments(id) {
        id -> Integer,
        recorded_at -> Text,
        payload -> Binary,
    }
}

#[derive(Eq, PartialEq, Hash)]
struct Latest;

impl Request for Latest {
    type Output = Vec<(i32, String)>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(attachments::table
            .order(attachments::id.desc())
            .limit(1)
            .select((attachments::id, attachments::recorded_at))
            .load(conn)?)
    }
}

fn check_stored(oracle: &Connection, expected: &[(i32, &str, &[u8])]) {
    let mut query = oracle
        .prepare(
            "SELECT id, typeof(recorded_at), CAST(recorded_at AS BLOB), payload
             FROM attachments ORDER BY id",
        )
        .unwrap();
    let mut rows = query.query([]).unwrap();
    for &(id, date, payload) in expected {
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<_, i32>(0).unwrap(), id);
        assert_eq!(row.get::<_, String>(1).unwrap(), "text");
        assert_eq!(row.get::<_, Vec<u8>>(2).unwrap(), date.as_bytes());
        assert_eq!(row.get::<_, Vec<u8>>(3).unwrap(), payload);
    }
    assert!(rows.next().unwrap().is_none());
}

#[test]
fn metadata_preserves_utc_text_and_reads_the_full_attachment_only_on_demand() {
    const ORIGINAL: &str = "2000-02-29T23:59:59.123456Z";
    const EDITED: &str = "2026-01-01T00:00:00+00:00";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("attachments.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE attachments(
                id INTEGER PRIMARY KEY, recorded_at TEXT NOT NULL, payload BLOB NOT NULL
             )",
        )
        .unwrap();
    let bytes: Vec<u8> = (0_u32..131_072).flat_map(u32::to_le_bytes).collect();
    let older = b"older attachment".as_slice();
    for (id, data) in [(7, older), (12, bytes.as_slice())] {
        oracle
            .execute(
                "INSERT INTO attachments VALUES(?,?,?)",
                rusqlite::params![id, ORIGINAL, data],
            )
            .unwrap();
    }

    // Refuse even to prepare a SELECT that reads the payload while the list is active.
    let allow_payload = Arc::new(AtomicBool::new(false));
    let switch = Arc::clone(&allow_payload);
    let db = block_on(
        Database::builder(&path)
            .configure_connections(move |conn| {
                let switch = Arc::clone(&switch);
                conn.on_authorize(move |action| match action {
                    AuthorizerContext::Read(read)
                        if read.table == Some("attachments")
                            && read.column == Some("payload")
                            && !switch.load(Ordering::Acquire) =>
                    {
                        AuthorizerDecision::Deny
                    }
                    _ => AuthorizerDecision::Allow,
                });
                Ok::<_, std::io::Error>(())
            })
            .open(),
    )
    .unwrap();
    let mut live = block_on(db.observe(Latest)).unwrap();
    let Some(QueryState::Ready(original)) = block_on(live.next()) else {
        panic!("missing attachment metadata")
    };
    assert_eq!(original.as_slice(), [(12, ORIGINAL.to_owned())]);
    let change = crate::next_after(&mut live, || {
        let changed = block_on(db.write(|conn| {
            diesel::update(attachments::table.find(12))
                .set(attachments::recorded_at.eq(EDITED))
                .execute(conn)
        }))
        .unwrap();
        assert_eq!(changed, 1);
    });
    let QueryState::Ready(updated) = change else {
        panic!("live metadata read the protected payload")
    };
    assert_eq!(updated.as_slice(), [(12, EDITED.to_owned())]);

    let payload = |conn: &mut SqliteConnection| -> ReadResult<Vec<u8>> {
        Ok(attachments::table
            .find(12)
            .select(attachments::payload)
            .first(conn)?)
    };
    assert_eq!(
        block_on(db.read_with(payload)).unwrap_err().kind(),
        ErrorKind::Query
    );
    allow_payload.store(true, Ordering::Release);
    assert_eq!(block_on(db.read_with(payload)).unwrap(), bytes);
    block_on(db.close()).unwrap();

    let reopened = block_on(Database::open(&path)).unwrap();
    assert_eq!(
        block_on(reopened.read(Latest)).unwrap(),
        [(12, EDITED.to_owned())]
    );
    block_on(reopened.close()).unwrap();
    check_stored(&oracle, &[(7, ORIGINAL, older), (12, EDITED, &bytes)]);
}
