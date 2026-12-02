//! Exercises installed SQLite data through application-owned Diesel queries.

#[path = "database_cases/models/mod.rs"]
mod models;
#[path = "database_cases/queries/mod.rs"]
mod queries;
#[path = "database_cases/relations/mod.rs"]
mod relations;
#[path = "database_cases/setup/mod.rs"]
mod setup;
#[path = "database_cases/storage/mod.rs"]
mod storage;
#[path = "database_cases/temporary.rs"]
mod temporary;

use diesel::{
    deserialize::{self, FromSql},
    prelude::*,
    sql_types::{Integer, Nullable},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};

/// Arms an existing lease before the write, then waits only for actual wake-ups.
fn next_after<T>(
    live: &mut rca_sqlite::Observation<T>,
    commit: impl FnOnce(),
) -> rca_sqlite::QueryState<T> {
    use std::{
        pin::pin,
        sync::{Arc, mpsc},
        task::{Context, Poll, Wake, Waker},
        time::{Duration, Instant},
    };
    struct Signal(mpsc::SyncSender<()>);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.0.try_send(());
        }
    }
    let (send, receive) = mpsc::sync_channel(1);
    let waker = Waker::from(Arc::new(Signal(send)));
    let mut context = Context::from_waker(&waker);
    let mut next = pin!(live.next());
    assert!(next.as_mut().poll(&mut context).is_pending());
    commit();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .expect("database observation stalled");
        receive
            .recv_timeout(remaining)
            .expect("no wake after write");
        if let Poll::Ready(state) = next.as_mut().poll(&mut context) {
            return state.expect("database closed before the update");
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Checked(i32);

impl FromSql<Integer, Sqlite> for Checked {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Long) {
            return Err("expected an integer, not a coerced value".into());
        }
        Ok(Self(i32::try_from(bytes.read_long())?))
    }
}

#[derive(Debug, QueryableByName, PartialEq, Eq)]
struct Reading {
    #[diesel(sql_type = Nullable<Integer>)]
    value: Option<Checked>,
}

#[derive(QueryableByName)]
struct Native {
    #[diesel(sql_type = Integer)]
    value: i32,
}
