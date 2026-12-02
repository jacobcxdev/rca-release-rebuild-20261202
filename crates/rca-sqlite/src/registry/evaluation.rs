//! Checks whether a pinned SQLite snapshot can reuse a request's previous answer.

use std::cell::Cell;

use diesel::SqliteConnection;

use crate::Request;
use crate::changes::Changes;
use crate::projection::Shape;
use crate::query::{PassMemo, QueryReader, ScopeToken};
use crate::{connection, transaction};

/// Match adjacent pins on the one read-only pager, never historic snapshots.
/// Once a step differs (including MAX -> 0) later equality cannot revive it.
pub(super) fn continue_cut(epoch: &Cell<Option<u32>>, pinned: Option<u32>) {
    if epoch.get() != pinned {
        epoch.set(None);
    }
}

/// Database inputs the reader can use to rule out unrelated writes.
pub(super) enum ReadSet {
    /// The fetch may depend on any database input.
    Opaque,
    /// The sealed projection looked up one key, whether or not that row existed.
    Row,
    /// SQLite identified every table used by this execution of a scoped request.
    Tables(crate::custody::ReadRegion),
}

/// Returns a fresh answer, or `None` when a confirmed update cannot affect it.
pub(super) fn evaluate<R: Request>(
    request: &R,
    conn: &mut SqliteConnection,
    policy: Option<&crate::ReaderPolicyReceipt>,
    changes: &Changes,
    previous: &ReadSet,
    epoch: &Cell<Option<u32>>,
    memo: &PassMemo,
) -> transaction::Attempt<Option<(R::Output, ReadSet)>> {
    if let Some(policy) = policy
        && let Some(fetch) = request.scoped_fetch(ScopeToken::NEW)
    {
        return transaction::read(conn, |conn| {
            let owns = policy.pin(conn)?;
            if epoch.get().is_some() {
                continue_cut(
                    epoch,
                    owns.then(|| connection::pinned_epoch(conn)).flatten(),
                );
            }
            if epoch.get().is_some()
                && let ReadSet::Tables(region) = previous
                && changes.confirmed_disjoint(|table, _| !region.contains_table(table))
                    == Some(true)
            {
                return Ok(None);
            }
            let mut reader = if owns && let Some(current) = epoch.get() {
                QueryReader::with_pass(conn, policy, memo, current)
            } else {
                QueryReader::new(conn, owns.then_some(policy))
            };
            let value = fetch(request, &mut reader)?;
            let region = reader.into_region().filter(|_| policy.active());
            if region.is_none() {
                epoch.set(None);
            }
            // Replace the old read set only after this transaction commits.
            // Writes during the fetch remain queued for the next reader pass.
            Ok(Some((
                value,
                region.map_or(ReadSet::Opaque, ReadSet::Tables),
            )))
        });
    }
    let Some((policy, key)) =
        policy.and_then(|policy| crate::projection::known_row(request).map(|key| (policy, key)))
    else {
        epoch.set(None);
        return transaction::observe(conn, |conn| {
            request
                .fetch(conn)
                .map(|value| Some((value, ReadSet::Opaque)))
        });
    };
    transaction::read(conn, |conn| {
        let owns = policy.pin(conn)?;
        // Sample only after the ordinary authorised main-file read took its
        // snapshot. An idle pager can still report the previous snapshot.
        if epoch.get().is_some() {
            let pinned = owns.then(|| connection::pinned_epoch(conn)).flatten();
            continue_cut(epoch, pinned);
        }
        let disjoint = epoch
            .get()
            .and_then(|_| changes.confirmed_disjoint(|table, id| key.disjoint(table, id)));
        if let Some(disjoint) = disjoint {
            if !matches!(previous, ReadSet::Row) || !key.resolves_to_main(conn) {
                // A view, virtual table, or other opaque expression can run
                // host code when evaluated. Do not carry custody beyond it.
                epoch.set(None);
            } else if disjoint {
                return Ok(None);
            }
        }
        let answer = request.fetch(conn)?;
        let intersected = matches!(previous, ReadSet::Row)
            && key.main_projection()
            && disjoint == Some(false)
            && epoch.get().is_some();
        // The table's key and stored columns do not depend on whether this lookup found a row.
        // Keep only its shape; publish the answer from this read.
        let carried = intersected && policy.active() && {
            continue_cut(epoch, connection::pinned_epoch(conn));
            epoch.get().is_some()
        };
        if intersected && !carried {
            // Permission or the pinned transaction changed. Re-establish the shape normally.
            epoch.set(None);
        }
        let observed = if carried {
            Shape::Row
        } else if owns && policy.active() {
            key.shape(conn)
        } else {
            Shape::Opaque
        };
        if observed == Shape::Opaque {
            epoch.set(None);
        }
        Ok(Some((
            answer,
            if observed == Shape::Row {
                ReadSet::Row
            } else {
                ReadSet::Opaque
            },
        )))
    })
}
