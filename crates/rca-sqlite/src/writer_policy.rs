//! Observes permitted statement preparation and physical row changes on one owned writer.

use crate::changes::Changes;
use diesel::{
    SqliteConnection,
    sqlite::{AuthorizerContext, AuthorizerDecision, SqliteChangeOps, SqliteUpdateRouter},
};
use std::{
    fmt,
    sync::{Arc, Mutex},
};

mod scalar;
#[cfg(test)]
mod tests;

/// Installs the application's complete, known policy on its new writer.
///
/// The host must own the authoriser and update hook. It must also control every
/// extension and callback that can use this connection. If ownership is unknown,
/// keep the default broad observation.
pub struct WriterPolicySlot<'a> {
    /// New writer whose authoriser and update hook the application owns.
    pub(crate) conn: &'a mut SqliteConnection,
    /// Receives the policy that shares this writer's callbacks.
    pub(crate) installed: &'a mut Option<WriterPolicy>,
}

impl fmt::Debug for WriterPolicySlot<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriterPolicySlot").finish_non_exhaustive()
    }
}

/// A tentative row is meaningful only for the writer that observed this origin.
#[derive(Default)]
pub(crate) struct WriterPolicy {
    /// A reader cannot skip work once this writer loses its last source of precise changes.
    pub(crate) reader: Option<crate::ReaderPolicyReceipt>,
    /// Transaction stage shared by the writer and its two callbacks.
    scope: Arc<Mutex<Scope>>,
    /// Initial data version on this writer. Without it, all queries need a refresh.
    origin: Option<i64>,
    /// Caches table shapes for scalar updates at the initial data version.
    scalar: scalar::Shapes,
}

/// Selects the callback events that count towards a single update.
#[derive(Default)]
enum Scope {
    /// Ignore callbacks outside an observed transaction.
    #[default]
    Idle,
    /// The next authoriser event must begin the writer's transaction.
    WaitingForBegin,
    /// The authoriser saw a direct `BEGIN` and no further action yet.
    SawBegin,
    /// Collect statement and row events until the writer checks the affected row count.
    Scalar(scalar::Observation),
    /// The statement qualifies. Only one outer commit may follow.
    Pending {
        /// Table identified by both the statement and the update hook.
        table: String,
        /// Physical row identified by the update hook.
        id: i64,
        /// Data version after connection setup and before the first caller write.
        origin: i64,
        /// The authoriser saw the outer commit. The commit can still fail.
        commit: bool,
    },
}

impl WriterPolicySlot<'_> {
    /// Installs an allow-all authoriser and update hook for ordinary typed mutations.
    ///
    /// This method replaces both SQLite callbacks. Do not call this on behalf of an
    /// unknown installer or after an extension has prepared application schema.
    /// An unaccounted callback can change another table without an update event.
    /// Raw writer access or an unsupported effect makes observations broad.
    ///
    /// # Panics
    ///
    /// If a previous panic poisoned the policy lock, the next SQLite callback that
    /// takes the lock panics. A panic in either callback aborts the process.
    pub fn track_statements(self) {
        let policy = WriterPolicy::default();
        let auth = Arc::clone(&policy.scope);
        self.conn.on_authorize(move |action| {
            let mut scope = auth.lock().expect("writer policy lock poisoned");
            match &mut *scope {
                // SQLite does not allow transaction control inside a trigger or view.
                Scope::WaitingForBegin
                    if matches!(action, AuthorizerContext::Transaction(x) if x.operation == Some("BEGIN")) =>
                {
                    *scope = Scope::SawBegin;
                }
                Scope::Pending { commit, .. }
                    if !*commit
                        && matches!(action, AuthorizerContext::Transaction(x) if x.operation == Some("COMMIT")) =>
                {
                    *commit = true;
                }
                Scope::WaitingForBegin | Scope::SawBegin | Scope::Pending { .. } => {
                    *scope = Scope::Idle;
                }
                Scope::Scalar(s) => s.authorise(action),
                Scope::Idle => {}
            }
            AuthorizerDecision::Allow
        });
        let rows = Arc::clone(&policy.scope);
        self.conn.on_update(
            SqliteUpdateRouter::new().on_any(SqliteChangeOps::ALL, move |event| {
                let mut scope = rows.lock().expect("writer policy lock poisoned");
                match &mut *scope {
                    Scope::Scalar(s) => s.changed(event),
                    Scope::Pending { .. } => *scope = Scope::Idle,
                    Scope::Idle | Scope::WaitingForBegin | Scope::SawBegin => {}
                }
            }),
        );
        *self.installed = Some(policy);
    }
}

impl WriterPolicy {
    /// Takes the first writer sample after WAL setup, before any caller can write.
    pub(crate) fn start(&mut self, conn: &mut SqliteConnection) -> Option<i64> {
        self.origin = conn
            .immediate_transaction(crate::connection::data_version)
            .ok();
        if self.origin.is_none() {
            self.retire_reader();
        }
        self.origin
    }

    /// Stops recording read dependencies that no later write can use.
    pub(crate) fn retire_reader(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.revoke();
        }
    }

    /// Watches for the writer's `BEGIN IMMEDIATE` without another SQL statement.
    pub(crate) fn begin(&self) {
        *self.scope.lock().expect("writer policy lock poisoned") = Scope::WaitingForBegin;
    }
}
