//! Challenges the open acknowledgement after both workers have started.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{Context, Wake, Waker},
};

use rca_sqlite::{Database, ErrorKind, WriteError};

use super::{DEADLINE, pending, wait};

/// Parks the writer inside the receiver's wake before unwinding from it.
struct PanicWake {
    entered: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl Wake for PanicWake {
    fn wake(self: Arc<Self>) {
        self.entered.send(()).unwrap();
        self.resume.lock().unwrap().recv_timeout(DEADLINE).unwrap();
        panic!("injected open acknowledgement waker panic");
    }
}

#[test]
fn startup_waker_unwind_rejects_admitted_work_and_joins_both_workers() {
    let dir = tempfile::tempdir().unwrap();
    let (finish_migration, migrating) = mpsc::channel();
    let mut open = Box::pin(
        Database::builder(dir.path().join("open.sqlite"))
            .create_if_missing(true)
            .migrate(move |_| migrating.recv_timeout(DEADLINE))
            .open(),
    );
    let (entered, waking) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let waker = Waker::from(Arc::new(PanicWake {
        entered,
        resume: Mutex::new(parked),
    }));
    assert!(
        open.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    finish_migration.send(()).unwrap();
    waking.recv_timeout(DEADLINE).unwrap();

    // The oneshot has delivered the value before calling the waker. This
    // handle can admit a write before the startup notification unwinds.
    let db = wait(open).unwrap();
    let witness = Arc::new(AtomicBool::new(false));
    let called_by_job = Arc::clone(&witness);
    let mut queued = Box::pin(db.write(move |_| {
        called_by_job.store(true, Ordering::Release);
        Ok::<_, ()>(())
    }));
    pending(queued.as_mut());
    resume.send(()).unwrap();
    let Err(WriteError::Database(error)) = wait(queued) else {
        panic!("startup loss must reject the write as not executed");
    };
    assert_eq!(error.kind(), ErrorKind::WorkerLost);
    assert!(!witness.load(Ordering::Acquire));
    assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
}
