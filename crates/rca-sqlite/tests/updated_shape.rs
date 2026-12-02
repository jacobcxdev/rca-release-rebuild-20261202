//! Checks when a matching UPDATE may reuse an observed row's verified table shape.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use diesel::connection::{InstrumentationEvent, set_default_instrumentation};
use diesel::prelude::*;
use rca_sqlite::{Database, Observation, QueryState, ReaderPolicyReceipt, by_key};
use rusqlite::{Connection, OpenFlags};

diesel::table! { main.docs(id) { id -> BigInt, body -> Binary, peer -> Binary, } }
diesel::table! { main.attachments(id) { id -> BigInt, payload -> Binary, } }

#[derive(Default)]
struct Trace {
    body: usize,
    peer: usize,
    payload: usize,
    marker: usize,
    shape: usize,
    transactions: usize,
    outside: Option<PathBuf>,
    revoke: Option<ReaderPolicyReceipt>,
    revoke_at_commit: Option<ReaderPolicyReceipt>,
    revoked: bool,
}

// This integration-test process runs one test and owns its instrumentation.
static TRACE: Mutex<Option<Trace>> = Mutex::new(None);

fn instrument(event: &InstrumentationEvent<'_>) {
    if std::thread::current().name() != Some("rca-sqlite-reader") {
        return;
    }
    let mut slot = TRACE.lock().unwrap();
    let Some(trace) = &mut *slot else { return };
    if let InstrumentationEvent::BeginTransaction { .. } = event {
        trace.transactions += 1;
        // Commit after the matching request, before the next snapshot can skip its peers.
        if trace.body == 1
            && let Some(path) = trace.outside.take()
        {
            Connection::open(path)
                .unwrap()
                .execute("UPDATE attachments SET payload=X'AB00FF' WHERE id=8", [])
                .unwrap();
        }
        return;
    }
    if matches!(event, InstrumentationEvent::CommitTransaction { .. })
        && trace.transactions == 2
        && trace.body == 1
        && let Some(receipt) = trace.revoke_at_commit.take()
    {
        // The first unchanged peer has decided to skip. The next peer has not.
        receipt.revoke();
        trace.revoked = true;
    }
    let InstrumentationEvent::FinishQuery { query, error, .. } = event else {
        return;
    };
    let sql = query
        .to_string()
        .to_ascii_lowercase()
        .replace(['"', '`'], "");
    if sql.starts_with("select target.payload as value from main.attachments as target ") {
        trace.payload += 1;
    }
    if error.is_some() {
        return;
    }
    if sql.starts_with("select target.body ") {
        trace.body += 1;
        if let Some(receipt) = trace.revoke.take() {
            receipt.revoke();
            trace.revoked = true;
        }
    } else if sql.starts_with("select target.peer ") {
        trace.peer += 1;
    } else if sql.starts_with("select target.id ") {
        trace.marker += 1;
    } else if sql.starts_with("pragma main.table_") || sql.starts_with("pragma main.index_list") {
        trace.shape += 1;
    }
}

async fn next<T: Clone>(lease: &mut Observation<T>) -> T {
    match lease.next().await {
        Some(QueryState::Ready(value)) => (*value).clone(),
        _ => panic!("missing committed observation"),
    }
}

fn expected(oracle: &Connection) -> (Vec<u8>, Vec<u8>, i64) {
    oracle
        .query_row(
            "SELECT a.body, b.peer, a.id FROM main.docs a, main.docs b WHERE a.id=8 AND b.id=7",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

async fn update(db: &Database, body: &[u8]) {
    let statement = diesel::update(docs::table.find(8_i64)).set(docs::body.eq(body.to_vec()));
    assert_eq!(db.execute_statement(statement).await.unwrap(), 1);
}

fn stored_attachment(oracle: &Connection) -> Vec<u8> {
    oracle
        .query_row("SELECT payload FROM main.attachments WHERE id=8", [], |r| {
            r.get(0)
        })
        .unwrap()
}

fn database_file() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("updated.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB NOT NULL, peer BLOB NOT NULL);
         INSERT INTO docs VALUES (7,x'10',x'0080FF'),(8,x'FF00',x'11');
         CREATE TABLE attachments(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);
         INSERT INTO attachments VALUES (8,x'00FF81');",
        )
        .unwrap();
    (dir, path)
}

async fn check_outside_write(
    path: &Path,
    db: &Database,
    attachment: &Observation<Option<Vec<u8>>>,
    marker: &mut Observation<Option<i64>>,
) {
    *TRACE.lock().unwrap() = Some(Trace {
        outside: Some(path.to_owned()),
        ..Trace::default()
    });
    update(db, &[8, 0, 255]).await;
    assert_eq!(next(marker).await, Some(8));
    assert!(matches!(attachment.snapshot(), QueryState::Ready(ref p)
        if p.as_deref() == Some(&[0xAB, 0, 255][..])));
    let trace = TRACE.lock().unwrap().take().unwrap();
    assert!(
        trace.outside.is_none(),
        "outside writer did not run before the first marker"
    );
    assert!(trace.payload > 0, "outside commit requires a fresh read");
}

async fn rejected_write(db: &Database) {
    let rejected = db
        .write(|conn| {
            diesel::update(attachments::table.find(8_i64))
                .set(attachments::payload.eq(vec![1_u8, 2]))
                .execute(conn)?;
            Err::<(), _>(diesel::result::Error::RollbackTransaction)
        })
        .await;
    assert!(matches!(
        rejected,
        Err(rca_sqlite::WriteError::Rejected(
            diesel::result::Error::RollbackTransaction
        ))
    ));
}

async fn check_revocation_at_commit(
    db: &Database,
    policy: ReaderPolicyReceipt,
    attachment: &Observation<Option<Vec<u8>>>,
    marker: &mut Observation<Option<i64>>,
    expected: Vec<u8>,
) {
    *TRACE.lock().unwrap() = Some(Trace {
        revoke_at_commit: Some(policy),
        ..Trace::default()
    });
    update(db, &[5, 0, 255]).await;
    assert_eq!(next(marker).await, Some(8));
    let trace = TRACE.lock().unwrap().take().unwrap();
    assert!(trace.revoked);
    assert_eq!(trace.peer, 0, "the first peer already checked its snapshot");
    assert_eq!(trace.payload, 1, "the next peer must read after revocation");
    assert!(matches!(attachment.snapshot(), QueryState::Ready(ref p)
        if p.as_ref() == &Some(expected)));
}

#[derive(Clone, Copy)]
enum Scenario {
    Ordinary,
    OutsideWrite,
    RevokeAtCommit,
}

async fn run(scenario: Scenario) {
    let (_dir, path) = database_file();
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
    let oracle = Connection::open_with_flags(&path, flags).unwrap();
    let saved_payload = || stored_attachment(&oracle);
    let (send, recv) = mpsc::channel();
    let db = Database::builder(&path)
        .track_keyed_updates()
        .install_reader_policy(move |slot| send.send(slot.install_transparent()).unwrap())
        .open()
        .await
        .unwrap();
    let policy = recv.recv().unwrap();

    *TRACE.lock().unwrap() = Some(Trace::default());
    // Both peers follow the matching read; receipt by the final marker closes this pass.
    let mut changed = db.observe(by_key(docs::body, 8)).await.unwrap();
    let mut peer = db.observe(by_key(docs::peer, 7)).await.unwrap();
    let mut attachment = db.observe(by_key(attachments::payload, 8)).await.unwrap();
    let mut marker = db.observe_latest(by_key(docs::id, 8)).await.unwrap();
    let (initial, stable, id) = expected(&oracle);
    assert_eq!(next(&mut changed).await, Some(initial));
    assert_eq!(next(&mut peer).await, Some(stable));
    assert_eq!(next(&mut attachment).await, Some(saved_payload()));
    assert_eq!(next(&mut marker).await, Some(id));
    assert!(TRACE.lock().unwrap().take().unwrap().shape >= 3);

    // Pay for cold writer discovery before counting either warm pass.
    update(&db, &[1, 255]).await;
    let (warm, _, id) = expected(&oracle);
    assert_eq!(next(&mut changed).await, Some(warm));
    assert_eq!(next(&mut marker).await, Some(id));
    match scenario {
        Scenario::OutsideWrite => {
            check_outside_write(&path, &db, &attachment, &mut marker).await;
            db.close().await.unwrap();
            return;
        }
        Scenario::RevokeAtCommit => {
            check_revocation_at_commit(&db, policy, &attachment, &mut marker, saved_payload())
                .await;
            db.close().await.unwrap();
            return;
        }
        Scenario::Ordinary => {}
    }

    for (value, revoke) in [(vec![0, 255, 2], false), (vec![128, 0, 3], true)] {
        *TRACE.lock().unwrap() = Some(Trace {
            revoke: revoke.then(|| policy.clone()),
            ..Trace::default()
        });
        update(&db, &value).await;
        let (stored, neighbour, id) = expected(&oracle);
        assert_eq!(stored, value);
        assert_eq!(next(&mut changed).await, Some(stored));
        assert_eq!(next(&mut marker).await, Some(id));
        assert!(
            matches!(peer.snapshot(), QueryState::Ready(ref p) if p.as_ref() == &Some(neighbour))
        );
        assert!(
            matches!(attachment.snapshot(), QueryState::Ready(ref p) if p.as_ref() == &Some(saved_payload()))
        );
        let trace = TRACE.lock().unwrap().take().unwrap();
        assert_eq!(trace.body, 1, "matching row must be read exactly once");
        assert_eq!(trace.marker, 1, "expected one complete pass");
        assert_eq!(trace.revoked, revoke);
        assert_eq!(
            trace.transactions,
            if revoke { 4 } else { 3 },
            "only the two silent peers may share a snapshot"
        );
        assert_eq!(
            trace.peer,
            usize::from(revoke),
            "wrong policy at the following peer"
        );
        assert_eq!(
            trace.payload,
            usize::from(revoke),
            "wrong policy for the same key on another table"
        );
        if !revoke {
            assert_eq!(trace.shape, 0, "matching UPDATE repeated table-shape SQL");
            let bytes = vec![255_u8, 0, 128, 42];
            let change = diesel::update(attachments::table.find(8_i64))
                .set(attachments::payload.eq(bytes.clone()));
            assert_eq!(db.execute_statement(change).await.unwrap(), 1);
            assert_eq!(saved_payload(), bytes);
            assert_eq!(next(&mut attachment).await, Some(bytes));
            assert_eq!(next(&mut marker).await, Some(id));
        }
    }
    rejected_write(&db).await;
    assert_eq!(saved_payload(), [255, 0, 128, 42]);
    assert!(
        matches!(attachment.snapshot(), QueryState::Ready(ref p) if p.as_ref() == &Some(saved_payload()))
    );
    db.close().await.unwrap();
}

#[test]
fn a_successful_update_preserves_shape_only_with_reader_custody() {
    set_default_instrumentation(|| {
        Some(Box::new(|event: InstrumentationEvent<'_>| {
            instrument(&event);
        }))
    })
    .unwrap();
    let (done, wait) = mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        futures_executor::block_on(async {
            run(Scenario::OutsideWrite).await;
            run(Scenario::RevokeAtCommit).await;
            run(Scenario::Ordinary).await;
        });
        let _ = done.send(());
    });
    match wait.recv_timeout(Duration::from_secs(10)) {
        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("updated shape check stalled"),
    }
}
