//! Times durable commits, fresh reader replies, and live deliveries separately.
//!
//! Pass `all` or one case name to the executable. Each case creates a
//! local WAL database. CSV times are nanoseconds from submission, not additive
//! stages. The fresh read is not a barrier for every live query. A dash means
//! there was no subscriber. No timing is a pass/fail threshold.

mod fixture;

use std::env;
use std::sync::{Arc, atomic::Ordering, mpsc};
use std::time::{Duration, Instant};

use diesel::prelude::*;
use fixture::{Answer, Case, Counts, Topic, docs, payload};
use futures_executor::block_on;
use futures_util::{FutureExt, future::join};
use rca_sqlite::{Database, Observation, QueryState};

// Each iteration waits for the deliveries required by its case before the next write.
const WRITES: u8 = 32;
type Lease = Observation<Answer>;

fn main() {
    let mut args = env::args().skip(1);
    let first = args.next();
    let selected = match first.as_deref() {
        Some("--bench") => args.next().unwrap_or_else(|| "all".to_owned()),
        Some(case) => case.to_owned(),
        None => "--test".to_owned(),
    };
    assert!(
        args.all(|arg| arg == "--bench"),
        "expected at most one case name"
    );
    println!("sample,case,step,ack_ns,reader_ns,first_receipt_ns,last_receipt_ns");
    if selected == "--test" {
        run(Case::One, 1);
        return;
    }
    for case in Case::ALL {
        if selected == "all" || selected == case.name() {
            run(case, WRITES);
        }
    }
    assert!(
        selected == "all" || Case::ALL.iter().any(|case| case.name() == selected),
        "unknown case name"
    );
}

fn ready(state: QueryState<Answer>) -> Arc<Answer> {
    match state {
        QueryState::Ready(rows) => rows,
        other => panic!("expected benchmark rows, got {other:?}"),
    }
}

fn register(case: Case, db: &Database, counts: &Arc<Counts>, step: u8) -> (Vec<Lease>, Duration) {
    let mut leases = Vec::with_capacity(case.leases());
    let mut registration = Duration::ZERO;
    for index in 0..case.leases() {
        let start = Instant::now();
        let mut lease = block_on(db.observe(Topic::new(case.topic(index), counts)))
            .expect("register benchmark query");
        registration += start.elapsed();
        let initial = if case.unread(index) {
            ready(lease.snapshot())
        } else {
            ready(block_on(lease.next()).expect("initial query delivery"))
        };
        initial.verify(case, index, step);
        leases.push(lease);
    }
    (leases, registration)
}

/// Times subscription drop and release of the last row payload from the same start.
fn retire(leases: Vec<Lease>, counts: &Counts, empty: &mpsc::Receiver<()>) -> (Duration, Duration) {
    let start = Instant::now();
    drop(leases);
    let caller = start.elapsed();
    while counts.bytes.load(Ordering::Acquire) != 0 {
        // A failure bound for missing retirement, not a performance budget.
        let limit = Duration::from_secs(10).saturating_sub(start.elapsed());
        empty
            .recv_timeout(limit)
            .expect("last query result retained");
    }
    (caller, start.elapsed())
}

/// Waits for the first changed answer. In the overlap case, one caller reads
/// all 32 subscriptions in registration order before it records the last time.
async fn receive(
    start: Instant,
    case: Case,
    leases: &mut [Lease],
    answers: &mut Vec<Arc<Answer>>,
) -> (Option<Duration>, Option<Duration>) {
    let mut first = None;
    let mut last = None;
    for (index, lease) in leases.iter_mut().enumerate() {
        if index != 0 && case != Case::Overlap {
            continue;
        }
        let answer = ready(lease.next().await.expect("updated query delivery"));
        let when = start.elapsed();
        first.get_or_insert(when);
        last = Some(when);
        answers.push(answer);
    }
    (first, last)
}

/// Reads the committed bytes on the database reader, after the writer has replied.
async fn write_then_read(
    db: &Database,
    body: Vec<u8>,
    start: Instant,
) -> (Duration, Duration, Vec<u8>) {
    let changed = db
        .write(move |conn| {
            diesel::update(docs::table.find(0))
                .set(docs::body.eq(body))
                .execute(conn)
        })
        .await
        .expect("commit updated payload");
    let ack = start.elapsed();
    assert_eq!(changed, 1);
    let actual = db
        .read_with(|conn| {
            Ok(docs::table
                .find(0)
                .select(docs::body)
                .first::<Vec<u8>>(conn)?)
        })
        .await
        .expect("fresh post-acknowledgement read");
    (ack, start.elapsed(), actual)
}

fn run(case: Case, writes: u8) {
    let dir = tempfile::tempdir().expect("temporary benchmark directory");
    let path = dir.path().join("live.sqlite");
    let oracle = fixture::seed(&path, case);
    let db = block_on(Database::open(&path)).expect("open benchmark database");
    fixture::check_settings(&db);
    let (zero, empty) = mpsc::sync_channel(1);
    let counts = Arc::new(Counts::new(zero));
    let mut leases = Vec::new();
    let mut registration = Duration::ZERO;
    let mut caller_drop = Duration::ZERO;
    let mut release = Duration::ZERO;
    let mut receipts = 0;

    for step in 1..=writes {
        if step == 1 || case == Case::Churn {
            let (registered, elapsed) = register(case, &db, &counts, step - 1);
            leases = registered;
            registration += elapsed;
        }
        let body = payload(0, step, case.width());
        let mut answers = Vec::with_capacity(leases.len());
        let start = Instant::now();
        // Poll next() before submitting the write. Neither timed endpoint waits
        // for the other. Each endpoint includes rescheduling this caller.
        let (received, (ack, reader, actual)) = block_on(join(
            receive(start, case, &mut leases, &mut answers),
            write_then_read(&db, body, start),
        ));
        assert!(
            actual == payload(0, step, case.width()),
            "fresh read returned the wrong document bytes"
        );
        receipts += answers.len();
        for (index, answer) in answers.into_iter().enumerate() {
            answer.verify(case, index, step);
        }
        if case == Case::Selective {
            for lease in leases.iter_mut().skip(1) {
                assert!(
                    lease.next().now_or_never().is_none(),
                    "equal answer redelivered"
                );
            }
        }
        if step == writes {
            for (index, lease) in leases.iter_mut().enumerate() {
                let latest = if case.unread(index) {
                    ready(block_on(lease.next()).expect("first late delivery"))
                } else {
                    ready(lease.snapshot())
                };
                latest.verify(case, index, step);
            }
        }
        if !leases.is_empty() && (case == Case::Churn || step == writes) {
            let (caller, retired) = retire(std::mem::take(&mut leases), &counts, &empty);
            caller_drop += caller;
            release += retired;
        }
        println!(
            "sample,{},{step},{},{},{},{}",
            case.name(),
            ack.as_nanos(),
            reader.as_nanos(),
            received
                .0
                .map_or_else(|| "-".to_owned(), |v| v.as_nanos().to_string()),
            received
                .1
                .map_or_else(|| "-".to_owned(), |v| v.as_nanos().to_string()),
        );
    }
    block_on(db.close()).expect("close benchmark database");
    fixture::verify_file(&oracle, case, writes);
    assert_eq!(counts.different.load(Ordering::Relaxed), receipts);
    println!(
        "counts,{},fetches={},equal={},different={},changed_receipts={},peak_result_payload_bytes={},registration_ns={},drop_ns={},last_result_release_ns={}",
        case.name(),
        counts.fetches.load(Ordering::Relaxed),
        counts.equal.load(Ordering::Relaxed),
        counts.different.load(Ordering::Relaxed),
        receipts,
        counts.peak.load(Ordering::Relaxed),
        registration.as_nanos(),
        caller_drop.as_nanos(),
        release.as_nanos(),
    );
}
