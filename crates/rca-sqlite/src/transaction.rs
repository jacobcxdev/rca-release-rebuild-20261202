//! Runs synchronous application work inside Diesel-managed transactions.

use diesel::{
    connection::{AnsiTransactionManager as Transactions, TransactionManager},
    result::Error as DieselError,
    sqlite::SqliteConnection,
};

use crate::error::{Error, ErrorKind, Operation, ReadResult, WriteError};

#[cfg(test)]
mod tests;

/// Separates a lost local connection (outer error) from a failed query (inner error).
pub(crate) type Attempt<T> = Result<ReadResult<T>, Error>;

/// Pins the observed snapshot before running the application's query.
pub(crate) fn observe<T>(
    conn: &mut SqliteConnection,
    fetch: impl FnOnce(&mut SqliteConnection) -> ReadResult<T>,
) -> Attempt<T> {
    read(conn, |conn| {
        pin_snapshot(conn)?;
        fetch(conn)
    })
}

/// Pins the main-file snapshot and captures lock failures at the failing call.
#[expect(
    unsafe_code,
    reason = "Diesel discards the SQLite result code needed to retry an observed read"
)]
pub(crate) fn pin_snapshot(conn: &mut SqliteConnection) -> ReadResult<()> {
    use libsqlite3_sys::{SQLITE_OK, sqlite3_exec, sqlite3_extended_errcode};
    use std::ptr;

    // SAFETY: The exclusive borrow owns this live handle for the whole call.
    // The handle never escapes. Reading the main schema pins the snapshot
    // without issuing transaction control or using Diesel's cached statements.
    // sqlite3_exec finalises its own statement. No callback or error buffer is used.
    let code = unsafe {
        conn.with_raw_connection(|db| {
            let result = sqlite3_exec(
                db,
                c"SELECT 1 FROM main.sqlite_schema LIMIT 1".as_ptr(),
                None,
                ptr::null_mut(),
                ptr::null_mut(),
            );
            if result == SQLITE_OK {
                result
            } else {
                // This was a valid call on an exclusively borrowed handle.
                // No intervening SQLite operation can replace its failure.
                sqlite3_extended_errcode(db)
            }
        })
    };
    if code == SQLITE_OK {
        Ok(())
    } else {
        Err(Error::sqlite_read(code))
    }
}

/// Runs a fresh read whose first database access determines its snapshot.
pub(crate) fn read<T>(
    conn: &mut SqliteConnection,
    fetch: impl FnOnce(&mut SqliteConnection) -> ReadResult<T>,
) -> Attempt<T> {
    if let Err(error) = Transactions::begin_transaction_sql(conn, "BEGIN") {
        return read_failure(error);
    }
    match fetch(conn) {
        Ok(value) => match Transactions::commit_transaction(conn) {
            Ok(()) => Ok(Ok(value)),
            Err(error) => read_failure(error),
        },
        Err(cause) => match Transactions::rollback_transaction(conn) {
            Ok(()) => Ok(Err(cause)),
            Err(rollback) => Err(Error::failed_rollback(
                Operation::Read,
                ErrorKind::WorkerLost,
                Box::new(cause),
                Box::new(rollback),
            )),
        },
    }
}

/// Distinguishes a broken read transaction, which stops the owner, from an ordinary query error.
fn read_failure<T>(error: DieselError) -> Attempt<T> {
    match error {
        DieselError::RollbackErrorOnCommit {
            commit_error,
            rollback_error,
        } => Err(Error::failed_rollback(
            Operation::Read,
            ErrorKind::WorkerLost,
            commit_error,
            rollback_error,
        )),
        DieselError::BrokenTransactionManager
        | DieselError::AlreadyInTransaction
        | DieselError::NotInTransaction => Err(Error::caused(
            Operation::Read,
            ErrorKind::WorkerLost,
            Box::new(error),
        )),
        _ => Ok(Err(Error::from(error))),
    }
}

/// Holds one worker connection and its commit and rollback hooks.
pub(crate) struct Writer {
    /// Tracks writes when the builder installed the built-in or host-supplied policy.
    pub(crate) policy: Option<crate::writer_policy::WriterPolicy>,
    /// The private connection passed to admitted writes.
    conn: SqliteConnection,
    /// Tracks whether the original write transaction still exists.
    gate: CommitGate,
}

impl Writer {
    /// Installs the two SQLite hooks once for this worker.
    pub(crate) fn new(mut conn: SqliteConnection) -> Self {
        let gate = CommitGate::install(&mut conn);
        Self {
            conn,
            gate,
            policy: None,
        }
    }

    /// Runs one callback inside the owner's transaction.
    pub(crate) fn write<T, E>(
        &mut self,
        apply: impl FnOnce(&mut SqliteConnection) -> Result<T, E>,
    ) -> Result<T, WriteError<E>> {
        // Application code can replace a callback or retain access to native state.
        // No future transaction on this connection may rely on earlier custody.
        if let Some(mut policy) = self.policy.take() {
            policy.retire_reader();
        }
        self.gate.run(&mut self.conn, Operation::Write, apply)
    }

    /// Samples on the original writer; its own successful commits do not advance this value.
    pub(crate) fn version(&mut self) -> Option<i64> {
        let policy = self.policy.as_mut()?;
        let version = crate::connection::data_version(&mut self.conn).ok();
        policy.confirm_version(version);
        version
    }

    /// Captures only this statement's real preparation and physical update.
    pub(crate) fn execute_statement<Q: crate::DatabaseStatement>(
        &mut self,
        query: Q,
    ) -> Result<(usize, crate::changes::Changes), WriteError<DieselError>> {
        use crate::changes::Changes;
        use diesel::query_dsl::methods::ExecuteDsl;
        let Some(policy) = self.policy.as_mut().filter(|_| Q::UPDATE) else {
            return self
                .write(move |c| ExecuteDsl::execute(query, c))
                .map(|n| (n, Changes::All));
        };
        policy.begin();
        let result = self.gate.run(&mut self.conn, Operation::Write, |c| {
            policy.start_scalar();
            let count = ExecuteDsl::execute(query, c)?;
            policy.check_scalar(c, count);
            Ok(count)
        });
        let supplied = policy.finish_scalar(result.is_ok());
        result.map(|count| (count, supplied))
    }
}

/// Keeps the initiating operation on failures from the shared transaction boundary.
pub(crate) fn immediate<T, E>(
    conn: &mut SqliteConnection,
    operation: Operation,
    apply: impl FnOnce(&mut SqliteConnection) -> Result<T, E>,
) -> Result<T, WriteError<E>> {
    CommitGate::install(conn).run(conn, operation, apply)
}

/// Shares one phase with SQLite's callbacks on the writer thread.
struct CommitGate(std::sync::Arc<std::sync::atomic::AtomicU8>);

impl CommitGate {
    /// Only RCA can commit after the application callback returns.
    const OWNER: u8 = 0;
    /// Veto any commit before the callback returns.
    const APPLICATION: u8 = 1;
    /// A full rollback ended this write, even if a later savepoint opened another transaction.
    const ENDED: u8 = 2;
    /// SQLite reached its commit hook. A later error need not mean the write rolled back.
    const COMMIT_STARTED: u8 = 4;

    /// Hooks and owner run on the same thread; relaxed ordering suffices.
    fn install(conn: &mut SqliteConnection) -> Self {
        use diesel::sqlite::CommitDecision;
        use std::sync::{
            Arc,
            atomic::{AtomicU8, Ordering::Relaxed},
        };

        let phase = Arc::new(AtomicU8::new(Self::OWNER));
        let commit = Arc::clone(&phase);
        let rollback = Arc::clone(&phase);
        conn.on_commit(move || match commit.load(Relaxed) {
            Self::OWNER | Self::COMMIT_STARTED => {
                commit.store(Self::COMMIT_STARTED, Relaxed);
                CommitDecision::Proceed
            }
            _ => CommitDecision::Rollback,
        });
        // A WAL callback can start and roll back a different transaction after
        // the original write has committed. Keep the first commit attempt.
        conn.on_rollback(move || rollback.store(rollback.load(Relaxed) | Self::ENDED, Relaxed));
        Self(phase)
    }

    /// Admits a commit only if SQLite never rolled back the original transaction.
    fn run<T, E>(
        &self,
        conn: &mut SqliteConnection,
        operation: Operation,
        apply: impl FnOnce(&mut SqliteConnection) -> Result<T, E>,
    ) -> Result<T, WriteError<E>> {
        use std::sync::atomic::Ordering::Relaxed;
        // Keep Diesel's transaction depth in sync so nested transactions are savepoints.
        Transactions::begin_transaction_sql(conn, "BEGIN IMMEDIATE")
            .map_err(|cause| WriteError::Database(Error::diesel(operation, cause)))?;
        self.0.store(Self::APPLICATION, Relaxed);
        let result = apply(conn);
        if self.0.load(Relaxed) & Self::ENDED != 0 {
            // Keep the veto in place. The worker retires this connection, so even
            // an outermost savepoint opened after the loss cannot commit.
            return Err(WriteError::Indeterminate {
                reason: result.err(),
                error: Error::caused(
                    operation,
                    ErrorKind::Indeterminate,
                    Box::new(DieselError::RollbackTransaction),
                ),
            });
        }
        self.0.store(Self::OWNER, Relaxed);

        let value = match result {
            Ok(value) => value,
            Err(reason) => {
                return Err(match Transactions::rollback_transaction(conn) {
                    Ok(()) => WriteError::Rejected(reason),
                    Err(rollback) => WriteError::Indeterminate {
                        reason: Some(reason),
                        error: Error::caused(
                            operation,
                            ErrorKind::Indeterminate,
                            Box::new(rollback),
                        ),
                    },
                });
            }
        };
        // Diesel attempts rollback when a failed top-level commit leaves the
        // transaction open. Preserve both errors if that rollback also fails.
        Transactions::commit_transaction(conn).map_err(|cause| match cause {
            DieselError::RollbackErrorOnCommit {
                commit_error,
                rollback_error,
            } => WriteError::Indeterminate {
                reason: None,
                error: Error::failed_rollback(
                    operation,
                    ErrorKind::Indeterminate,
                    commit_error,
                    rollback_error,
                ),
            },
            cause => {
                if self.0.load(Relaxed) & Self::COMMIT_STARTED != 0
                    || matches!(
                        cause,
                        DieselError::BrokenTransactionManager | DieselError::NotInTransaction
                    )
                {
                    WriteError::Indeterminate {
                        reason: None,
                        error: Error::unconfirmed_commit(operation, cause),
                    }
                } else {
                    WriteError::Database(Error::diesel(operation, cause))
                }
            }
        })?;
        Ok(value)
    }
}
