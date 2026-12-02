//! Seeds fixed memberships and validates complete, ordered result bytes.

use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};

use diesel::prelude::*;
use futures_executor::block_on;
use rca_sqlite::{Database, ReadResult, Request};
use rusqlite::{Connection, params};

diesel::table! {
    docs (id) {
        id -> Integer,
        body -> Binary,
    }
}
diesel::table! {
    members (topic, doc) {
        topic -> Integer,
        doc -> Integer,
    }
}
diesel::allow_tables_to_appear_in_same_query!(docs, members);

const KEYS: u8 = 32;
const ROWS: u8 = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Case {
    Empty,
    One,
    Unread,
    Selective,
    Overlap,
    Long,
    Page,
    Churn,
}

impl Case {
    pub(super) const ALL: [Self; 8] = [
        Self::Empty,
        Self::One,
        Self::Unread,
        Self::Selective,
        Self::Overlap,
        Self::Long,
        Self::Page,
        Self::Churn,
    ];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Empty => "no-observers",
            Self::One => "one",
            Self::Unread => "identical-unread",
            Self::Selective => "selective",
            Self::Overlap => "overlap",
            Self::Long => "long-payload",
            Self::Page => "full-page",
            Self::Churn => "churn",
        }
    }

    pub(super) fn leases(self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Selective | Self::Overlap | Self::Unread => usize::from(KEYS),
            _ => 1,
        }
    }

    pub(super) fn topic(self, index: usize) -> i32 {
        let index = i32::try_from(index).expect("small fixed workload");
        match self {
            Self::Selective => index,
            Self::Overlap => i32::from(KEYS) + index,
            Self::Page => i32::from(KEYS) * 2,
            _ => 0,
        }
    }

    pub(super) fn unread(self, index: usize) -> bool {
        self == Self::Unread && index != 0
    }

    pub(super) fn width(self) -> usize {
        if self == Self::Long { 65_536 } else { 256 }
    }
}

/// The first two bytes identify the document and write. Other bytes expose truncation.
pub(super) fn payload(id: u8, version: u8, width: usize) -> Vec<u8> {
    let mut bytes = vec![id ^ version ^ 0xa5; width];
    bytes[..2].copy_from_slice(&[id, version]);
    bytes
}

pub(super) fn seed(path: &Path, case: Case) -> Connection {
    let mut conn = Connection::open(path).expect("open oracle connection");
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
         CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB NOT NULL);
         CREATE TABLE members(topic INTEGER, doc INTEGER, PRIMARY KEY(topic,doc)) WITHOUT ROWID;",
    )
    .expect("create benchmark schema");
    let tx = conn.transaction().expect("begin seed transaction");
    for id in 0..ROWS {
        // Only the document updated by the long-payload case needs a large body.
        let width = if id == 0 { case.width() } else { 256 };
        tx.execute(
            "INSERT INTO docs VALUES (?, ?)",
            params![id, payload(id, 0, width)],
        )
        .expect("seed document");
        tx.execute("INSERT INTO members VALUES (?, ?)", [KEYS * 2, id])
            .expect("seed full-page membership");
        if id < KEYS {
            tx.execute(
                "INSERT INTO members VALUES (?, ?), (?, 0)",
                [id, id, KEYS + id],
            )
            .expect("seed selective and overlapping memberships");
        }
    }
    tx.commit().expect("commit fixture");
    conn
}

pub(super) fn check_settings(db: &Database) {
    #[derive(QueryableByName)]
    struct Settings {
        #[diesel(sql_type = diesel::sql_types::Text)]
        mode: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        sync: i32,
    }
    let settings = block_on(db.write(|conn| {
        diesel::sql_query("SELECT journal_mode AS mode, synchronous AS sync FROM pragma_journal_mode, pragma_synchronous")
            .get_result::<Settings>(conn)
    })).expect("read actual writer settings");
    assert_eq!((settings.mode.as_str(), settings.sync), ("wal", 2));
}

pub(super) fn verify_file(conn: &Connection, case: Case, step: u8) {
    let mut stmt = conn
        .prepare("SELECT id,body FROM docs ORDER BY id")
        .expect("independent SQL");
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, u8>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .expect("read committed documents");
    let mut seen = 0;
    for row in rows {
        let (id, body) = row.expect("read committed document");
        assert_eq!(id, seen);
        let expected = if id == 0 {
            payload(id, step, case.width())
        } else {
            payload(id, 0, 256)
        };
        assert!(body == expected, "committed document {id} has wrong bytes");
        seen += 1;
    }
    assert_eq!(seen, ROWS);
}

pub(super) struct Counts {
    pub(super) fetches: AtomicUsize,
    pub(super) equal: AtomicUsize,
    pub(super) different: AtomicUsize,
    pub(super) bytes: AtomicUsize,
    pub(super) peak: AtomicUsize,
    zero: mpsc::SyncSender<()>,
}

impl Counts {
    pub(super) fn new(zero: mpsc::SyncSender<()>) -> Self {
        Self {
            fetches: AtomicUsize::new(0),
            equal: AtomicUsize::new(0),
            different: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            zero,
        }
    }
}

pub(super) struct Answer {
    rows: Vec<(i32, Vec<u8>)>,
    bytes: usize,
    counts: Arc<Counts>,
}

impl Answer {
    /// Builds expectations from fixture membership, not by issuing the tested join.
    pub(super) fn verify(&self, case: Case, index: usize, step: u8) {
        let page = case == Case::Page;
        assert_eq!(self.rows.len(), if page { usize::from(ROWS) } else { 1 });
        for (offset, (id, bytes)) in self.rows.iter().enumerate() {
            let id_expected = if page {
                ROWS - 1 - u8::try_from(offset).expect("fixed page size")
            } else if case == Case::Selective {
                u8::try_from(index).expect("fixed topic count")
            } else {
                0
            };
            assert_eq!(*id, i32::from(id_expected));
            let expected = if id_expected == 0 {
                payload(0, step, case.width())
            } else {
                payload(id_expected, 0, 256)
            };
            assert!(bytes == &expected, "wrong bytes for result row {offset}");
        }
    }
}

impl PartialEq for Answer {
    fn eq(&self, other: &Self) -> bool {
        let equal = self.rows == other.rows;
        let tally = if equal {
            &self.counts.equal
        } else {
            &self.counts.different
        };
        tally.fetch_add(1, Ordering::Relaxed);
        equal
    }
}
impl Eq for Answer {}

impl Drop for Answer {
    fn drop(&mut self) {
        // Signal only after the row payload allocations have actually been released.
        self.rows.clear();
        if self.counts.bytes.fetch_sub(self.bytes, Ordering::AcqRel) == self.bytes {
            let _ = self.counts.zero.try_send(());
        }
    }
}

pub(super) struct Topic {
    id: i32,
    counts: Arc<Counts>,
}

impl Topic {
    pub(super) fn new(id: i32, counts: &Arc<Counts>) -> Self {
        Self {
            id,
            counts: Arc::clone(counts),
        }
    }
}
impl PartialEq for Topic {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for Topic {}
impl Hash for Topic {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl Request for Topic {
    type Output = Answer;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Answer> {
        let rows = members::table
            .inner_join(docs::table.on(docs::id.eq(members::doc)))
            .filter(members::topic.eq(self.id))
            .order(docs::id.desc())
            .select((docs::id, docs::body))
            .load::<(i32, Vec<u8>)>(conn)?;
        let bytes = rows.iter().map(|(_, body)| body.len()).sum();
        self.counts.fetches.fetch_add(1, Ordering::Relaxed);
        let prior = self.counts.bytes.fetch_add(bytes, Ordering::AcqRel);
        self.counts.peak.fetch_max(prior + bytes, Ordering::Relaxed);
        Ok(Answer {
            rows,
            bytes,
            counts: Arc::clone(&self.counts),
        })
    }
}
