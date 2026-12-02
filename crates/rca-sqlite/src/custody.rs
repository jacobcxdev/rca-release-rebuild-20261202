//! Verifies that the host's complete read policy participated in this snapshot.

mod region;
#[cfg(test)]
mod tests;
pub(crate) use region::ReadRegion;

use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use diesel::SqliteConnection;
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision};

/// The reader can start a new snapshot check.
const IDLE: u8 = 0;
/// The reader awaits a schema read by this authoriser.
const WAITING: u8 = 1;
/// The authoriser saw the schema read for the current check.
const SEEN: u8 = 2;
/// The host permanently disabled selective reads for this receipt.
const REVOKED: u8 = 3;
/// The reader is tracking the tables used by one application statement.
const RECORDING: u8 = 4;

/// The installed reader's live policy and transient prepare observations.
#[derive(Default)]
struct Policy {
    /// Coordinates synchronous attribution and permanent revocation.
    phase: AtomicU8,
    /// Locked only for an explicitly tracked read.
    capture: Mutex<region::Capture>,
}

impl Policy {
    /// A damaged recorder loses its grant; the host's SQL still runs normally.
    fn capture(&self) -> Option<std::sync::MutexGuard<'_, region::Capture>> {
        if let Ok(capture) = self.capture.lock() {
            Some(capture)
        } else {
            self.phase.store(REVOKED, Ordering::Release);
            None
        }
    }
}

/// Installs a fixed read policy at the host's normal authorizer installation site.
///
/// Use this slot only in the application that already owns SQLite's single
/// authorizer slot and intends to install the complete policy here.
/// If a native extension replaces a built-in SQLite function or collation,
/// keep ordinary reader setup instead.
pub struct ReaderPolicySlot<'a> {
    /// The reader connection whose authoriser the host owns.
    pub(crate) conn: &'a mut SqliteConnection,
    /// Keeps the installed receipt for the reader's registry.
    pub(crate) installed: &'a mut Option<ReaderPolicyReceipt>,
}

impl fmt::Debug for ReaderPolicySlot<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReaderPolicySlot").finish_non_exhaustive()
    }
}

impl ReaderPolicySlot<'_> {
    /// Installs a read authoriser that permits every action.
    ///
    /// This replaces the authorizer; it is not a decorator for another policy.
    /// Every action is allowed. Do not use this in place of an application
    /// restriction. Any policy that decides access must use ordinary setup.
    #[must_use]
    pub fn install_transparent(self) -> ReaderPolicyReceipt {
        let state = Arc::new(Policy::default());
        let callback = Arc::clone(&state);
        self.conn.on_authorize(move |context| {
            if callback.phase.load(Ordering::Relaxed) == RECORDING {
                if let Some(mut capture) = callback.capture()
                    && !capture.observe(context)
                {
                    callback.phase.store(REVOKED, Ordering::Release);
                }
            } else if let AuthorizerContext::Read(read) = context
                && read.database == Some("main")
                && matches!(read.table, Some("sqlite_master" | "sqlite_schema"))
            {
                let _ = callback.phase.compare_exchange(
                    WAITING,
                    SEEN,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
            AuthorizerDecision::Allow
        });
        let receipt = ReaderPolicyReceipt(state);
        *self.installed = Some(receipt.clone());
        receipt
    }
}

/// Identifies one installed read policy; cloning does not create a second grant.
#[derive(Clone)]
pub struct ReaderPolicyReceipt(Arc<Policy>);

impl fmt::Debug for ReaderPolicyReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReaderPolicyReceipt")
            .finish_non_exhaustive()
    }
}

impl ReaderPolicyReceipt {
    /// Returns whether the receipt can start another snapshot check.
    pub(crate) fn active(&self) -> bool {
        self.0.phase.load(Ordering::Acquire) == IDLE
    }

    /// Permanently stops selective reads before the host hands its policy to anyone else.
    ///
    /// The installed access rules remain in force. This cannot interrupt a
    /// read already admitted on the reader thread.
    pub fn revoke(&self) {
        self.0.phase.store(REVOKED, Ordering::Release);
    }

    /// Pins the snapshot and reports whether this authoriser saw its schema read.
    pub(crate) fn pin(&self, conn: &mut SqliteConnection) -> crate::ReadResult<bool> {
        // Only this installation can acknowledge this uncached, synchronous
        // read. The previous transaction cannot leave an acknowledgement.
        let armed = self
            .0
            .phase
            .compare_exchange(IDLE, WAITING, Ordering::Acquire, Ordering::Relaxed)
            .is_ok();
        let result = crate::transaction::pin_snapshot(conn);
        if !armed {
            return result.map(|()| false);
        }
        let seen = self
            .0
            .phase
            .compare_exchange(SEEN, IDLE, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok();
        if !seen {
            let _ =
                self.0
                    .phase
                    .compare_exchange(WAITING, IDLE, Ordering::Relaxed, Ordering::Relaxed);
        }
        result.map(|()| seen)
    }

    /// Records the tables read by one controlled statement on the pinned reader.
    /// A cache hit supplies no new table information.
    /// An arbitrary connection callback cannot use this to certify its hidden reads.
    pub(crate) fn record_read<T>(
        &self,
        conn: &mut SqliteConnection,
        read: impl FnOnce(&mut SqliteConnection) -> crate::ReadResult<T>,
    ) -> crate::ReadResult<(T, Option<ReadRegion>)> {
        self.record_or_reuse(conn, None, read)
    }

    /// Reuses verified tables for the same statement and snapshot if SQLite did not prepare it again.
    pub(crate) fn record_or_reuse<T>(
        &self,
        conn: &mut SqliteConnection,
        cached: Option<(u32, ReadRegion)>,
        read: impl FnOnce(&mut SqliteConnection) -> crate::ReadResult<T>,
    ) -> crate::ReadResult<(T, Option<ReadRegion>)> {
        if self
            .0
            .phase
            .compare_exchange(IDLE, RECORDING, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return read(conn).map(|value| (value, None));
        }
        // Even a missing snapshot cannot disable supervision of connection-changing SQL.
        let epoch = crate::connection::pinned_epoch(conn);
        let reset = std::mem::DropGuard::new(&*self.0, |policy| {
            if let Some(mut capture) = policy.capture() {
                *capture = region::Capture::default();
            }
            let _ = policy.phase.compare_exchange(
                RECORDING,
                IDLE,
                Ordering::Release,
                Ordering::Relaxed,
            );
        });
        let value = read(conn)?;
        let facts = self
            .0
            .capture()
            .map(|mut capture| std::mem::take(&mut *capture));
        drop(reset);
        let region = facts.and_then(|facts| {
            if !self.active() || epoch.is_none() || crate::connection::pinned_epoch(conn) != epoch {
                return None;
            }
            if facts.untouched() {
                return cached.and_then(|(cut, region)| (Some(cut) == epoch).then_some(region));
            }
            facts.finish().filter(|region| {
                region.ordinary_main_tables(conn)
                    && self.active()
                    && crate::connection::pinned_epoch(conn) == epoch
            })
        });
        Ok((value, region))
    }
}
