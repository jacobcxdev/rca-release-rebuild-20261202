//! Describes database failures without printing application data.

use std::{error::Error as StdError, fmt, io, sync::Arc};

use diesel::result::{DatabaseErrorKind, Error as DieselError};

/// Erases the concrete type of a cause crossing a worker boundary.
pub(crate) type BoxError = Box<dyn StdError + Send + Sync>;

/// Identifies the operation that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Operation {
    /// Opening the database file or its workers.
    Open,
    /// Configuring a connection or checking its capabilities.
    Configure,
    /// Upgrading the application's schema.
    Migrate,
    /// Reading an owned result.
    Read,
    /// Committing an application write.
    Write,
    /// Checking for changes from another connection.
    Monitor,
    /// Closing the owner and joining its workers.
    Close,
}

/// Classifies a database failure independently of its diagnostic text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The database file or its workers could not be opened.
    Open,
    /// Required settings or capabilities were unavailable.
    Configuration,
    /// The application schema could not be upgraded.
    Migration,
    /// SQL execution or value conversion failed.
    Query,
    /// The application rejected the result of a read.
    Application,
    /// A query required a row but found none.
    NotFound,
    /// Another connection prevented the operation from proceeding.
    Contention,
    /// SQLite rejected a violated constraint.
    Constraint,
    /// The owner no longer accepts new operations.
    Closed,
    /// A worker or connection can no longer serve this owner.
    WorkerLost,
    /// The callback attempted to wait on its own owner.
    Reentrant,
    /// The operating system could not remove the owner's temporary database directory.
    Cleanup,
    /// The owner cannot establish whether the write committed.
    Indeterminate,
}

/// Keeps diagnostics in one allocation shared by leases and snapshots.
struct Details {
    /// Records where the failure occurred.
    operation: Operation,
    /// Drives handling without inspecting database or application messages.
    kind: ErrorKind,
    /// Is absent when Diesel discarded the precise result code.
    code: Option<i32>,
    /// Remains available for inspection but never appears in default formatting.
    source: Option<BoxError>,
    /// Preserves a second failure when the transaction also failed to roll back.
    rollback: Option<BoxError>,
}

/// Keeps a secondary file-removal failure separate from the original transaction report.
enum Report {
    /// Contains one operation's outcome and any rollback failure.
    Operation(Details),
    /// Adds a cleanup cause without mutating any clones of the primary error.
    WithCleanup {
        /// Retains the initiating operation, driver source, and rollback status.
        primary: Error,
        /// Reports why the temporary directory could not be removed.
        cleanup: io::Error,
    },
}

/// Reports an operation and category; explicit source inspection may reveal sensitive data.
///
/// Database errors compare equal when their operation, category, and optional
/// SQLite code match. Equality ignores diagnostic text and secondary failures.
/// An application error compares equal only to the same report or its clones.
#[derive(Clone)]
pub struct Error(Arc<Report>);

/// Reports a failed read, including an application-defined rejection.
pub type ReadError = Error;

/// Returns an owned answer or the error that prevented the read.
pub type ReadResult<T> = Result<T, ReadError>;

impl Error {
    /// Reads the initiating error independently of a later directory-removal failure.
    fn details(&self) -> &Details {
        match self.0.as_ref() {
            Report::Operation(details) => details,
            Report::WithCleanup { primary, .. } => primary.details(),
        }
    }

    /// Preserves an application error without making it eligible for automatic retry.
    #[must_use]
    pub fn application(cause: impl StdError + Send + Sync + 'static) -> Self {
        Self::caused(Operation::Read, ErrorKind::Application, Box::new(cause))
    }

    /// Identifies which operation failed.
    #[must_use]
    pub fn operation(&self) -> Operation {
        self.details().operation
    }

    /// Returns the category without exposing paths, bindings, or row contents.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        self.details().kind
    }

    /// Returns the extended SQLite result code when the driver identifies it unambiguously.
    ///
    /// For a rejected migration callback, this describes the Diesel or database error
    /// it returned directly. Custom application errors are not inspected for codes.
    #[must_use]
    pub fn sqlite_code(&self) -> Option<i32> {
        self.details().code
    }

    /// Returns the secondary rollback failure when an earlier cause is also available.
    #[must_use]
    pub fn rollback_error(&self) -> Option<&(dyn StdError + Send + Sync + 'static)> {
        self.details().rollback.as_deref()
    }

    /// Returns the directory-removal error if a temporary database also failed to open.
    ///
    /// The primary error still describes the operation and its transaction outcome.
    /// If only removal fails, the primary error has [`ErrorKind::Cleanup`] and
    /// its [source](StdError::source) holds the removal error instead.
    #[must_use]
    pub fn cleanup_error(&self) -> Option<&io::Error> {
        match self.0.as_ref() {
            Report::Operation(_) => None,
            Report::WithCleanup { cleanup, .. } => Some(cleanup),
        }
    }

    /// Attaches an independent removal failure without changing the original cause.
    pub(crate) fn with_cleanup(self, cleanup: io::Error) -> Self {
        Self(Arc::new(Report::WithCleanup {
            primary: self,
            cleanup,
        }))
    }

    /// Suppresses repeated database failures, never repeated application rejections.
    pub(crate) fn same_failure(&self, other: &Self) -> bool {
        self.kind() != ErrorKind::Application && self == other
    }

    /// Identifies transient contention for scheduling a new observed read.
    pub(crate) fn is_retryable(&self) -> bool {
        self.kind() == ErrorKind::Contention
    }

    /// Reports refusal after the owner stopped accepting work.
    pub(crate) fn closed(operation: Operation) -> Self {
        Self::new(operation, ErrorKind::Closed)
    }

    /// Reports that the worker can no longer serve an operation.
    pub(crate) fn worker_lost(operation: Operation) -> Self {
        Self::new(operation, ErrorKind::WorkerLost)
    }

    /// Rejects an operation that would wait for its own worker.
    pub(crate) fn reentrant(operation: Operation) -> Self {
        Self::new(operation, ErrorKind::Reentrant)
    }

    /// Creates an admission or worker error without an upstream cause.
    fn new(operation: Operation, kind: ErrorKind) -> Self {
        Self::from_parts(operation, kind, None, None, None)
    }

    /// Keeps an upstream cause in its original type for inspection.
    pub(crate) fn caused(operation: Operation, kind: ErrorKind, cause: BoxError) -> Self {
        Self::from_parts(operation, kind, None, Some(cause), None)
    }

    /// Keeps the migration callback's original error, separate from any rollback failure.
    pub(crate) fn migration_rejection(cause: BoxError, rollback: Option<Self>) -> Self {
        let code = if let Some(driver) = cause.downcast_ref::<DieselError>() {
            diesel_code(driver)
        } else {
            cause.downcast_ref::<Self>().and_then(Self::sqlite_code)
        };
        let kind = if rollback.is_some() {
            ErrorKind::Indeterminate
        } else {
            ErrorKind::Migration
        };
        Self::from_parts(
            Operation::Migrate,
            kind,
            code,
            Some(cause),
            rollback.map(|error| Box::new(error) as BoxError),
        )
    }

    /// Keeps a commit error without claiming that SQLite rolled back the write.
    pub(crate) fn unconfirmed_commit(operation: Operation, cause: DieselError) -> Self {
        Self::from_parts(
            operation,
            ErrorKind::Indeterminate,
            diesel_code(&cause),
            Some(Box::new(cause)),
            None,
        )
    }

    /// Keeps both the initiating cause and the unsuccessful rollback.
    pub(crate) fn failed_rollback(
        operation: Operation,
        kind: ErrorKind,
        cause: BoxError,
        rollback: BoxError,
    ) -> Self {
        Self::from_parts(operation, kind, None, Some(cause), Some(rollback))
    }

    /// Constructs the shareable, redacted failure from its available evidence.
    fn from_parts(
        operation: Operation,
        kind: ErrorKind,
        code: Option<i32>,
        source: Option<BoxError>,
        rollback: Option<BoxError>,
    ) -> Self {
        Self(Arc::new(Report::Operation(Details {
            operation,
            kind,
            code,
            source,
            rollback,
        })))
    }

    /// Classifies a Diesel error without parsing diagnostic text.
    pub(crate) fn diesel(operation: Operation, error: DieselError) -> Self {
        let code = diesel_code(&error);
        let kind = match &error {
            DieselError::NotFound => ErrorKind::NotFound,
            DieselError::DatabaseError(
                DatabaseErrorKind::CheckViolation
                | DatabaseErrorKind::NotNullViolation
                | DatabaseErrorKind::UniqueViolation
                | DatabaseErrorKind::ForeignKeyViolation
                | DatabaseErrorKind::RestrictViolation
                | DatabaseErrorKind::ExclusionViolation,
                _,
            ) => ErrorKind::Constraint,
            DieselError::BrokenTransactionManager => ErrorKind::WorkerLost,
            _ if operation == Operation::Configure => ErrorKind::Configuration,
            _ => ErrorKind::Query,
        };
        // A confirmed migration failure is reported as such, with its original
        // code and source. An unknown commit outcome is handled separately.
        let kind = if operation == Operation::Migrate {
            ErrorKind::Migration
        } else {
            kind
        };
        Self::from_parts(operation, kind, code, Some(Box::new(error)), None)
    }

    /// Records a result code read directly from the failed snapshot acquisition.
    pub(crate) fn sqlite_read(code: i32) -> Self {
        let cause = libsqlite3_sys::Error::new(code);
        // This statement only reads sqlite_schema. It cannot violate a row constraint.
        let kind = if cause.code == libsqlite3_sys::ErrorCode::DatabaseBusy {
            ErrorKind::Contention
        } else {
            ErrorKind::Query
        };
        Self::from_parts(
            Operation::Read,
            kind,
            Some(code),
            Some(Box::new(cause)),
            None,
        )
    }
}

/// Recovers only the SQLite codes that map one-to-one to a Diesel category.
fn diesel_code(error: &DieselError) -> Option<i32> {
    match error {
        DieselError::DatabaseError(DatabaseErrorKind::CheckViolation, _) => {
            Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK)
        }
        DieselError::DatabaseError(DatabaseErrorKind::NotNullViolation, _) => {
            Some(libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL)
        }
        // Diesel combines several native codes for unique and foreign-key failures.
        _ => None,
    }
}

impl From<DieselError> for Error {
    fn from(error: DieselError) -> Self {
        Self::diesel(Operation::Read, error)
    }
}

impl PartialEq for Error {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || (self.kind() != ErrorKind::Application
                && (self.operation(), self.kind(), self.sqlite_code())
                    == (other.operation(), other.kind(), other.sqlite_code()))
    }
}

impl Eq for Error {}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("operation", &self.operation())
            .field("kind", &self.kind())
            .field("sqlite_code", &self.sqlite_code())
            .finish_non_exhaustive()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "database {:?} failed: {:?}",
            self.operation(),
            self.kind()
        )
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.details().source.as_deref().map(|error| error as _)
    }
}

/// Distinguishes confirmed rejection from an unknown write outcome.
#[non_exhaustive]
pub enum WriteError<E> {
    /// The callback returned this reason and its transaction rolled back.
    Rejected(E),
    /// No commit occurred: admission, beginning the write, or committing failed.
    Database(Error),
    /// The write outcome could not be confirmed. Reconcile before retrying.
    Indeterminate {
        /// The original application rejection, if the callback returned one.
        reason: Option<E>,
        /// The worker, transaction, or rollback failure.
        error: Error,
    },
}

impl<E> fmt::Display for WriteError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(_) => f.write_str("application write rejected and rolled back"),
            Self::Database(error) => error.fmt(f),
            Self::Indeterminate { .. } => f.write_str("database write outcome is unknown"),
        }
    }
}

impl<E> fmt::Debug for WriteError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(_) => f.write_str("Rejected(..)"),
            Self::Database(error) => f.debug_tuple("Database").field(error).finish(),
            Self::Indeterminate { error, .. } => f
                .debug_struct("Indeterminate")
                .field("error", error)
                .finish_non_exhaustive(),
        }
    }
}

impl<E: StdError + 'static> StdError for WriteError<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Rejected(reason) => Some(reason),
            Self::Database(error) | Self::Indeterminate { error, .. } => Some(error),
        }
    }
}

#[cfg(test)]
mod tests;
