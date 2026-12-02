//! Bounds the physical effects carried from a known commit to the reader.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

/// Keep small commit bursts precise without making retained work grow with writer backlog.
/// At the thirty-third distinct physical row, refresh everything instead.
const ROW_LIMIT: usize = 32;

/// Distinct main-file rows. A certified update may affect any column in its row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Rows(BTreeSet<(String, i64)>);

/// A missing or incomplete certificate can never suppress a refresh.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum Changes {
    /// No managed commit has been published since the last take.
    #[default]
    None,
    /// The effects of at least one committed operation are not precisely known.
    All,
    /// The scalar update confirmed by the original writer after the reader's sample.
    ConfirmedUpdate {
        /// Main table that SQLite updated.
        table: String,
        /// Physical row that SQLite updated.
        id: i64,
    },
    /// All of these rows passed the same post-anchor writer confirmation.
    ConfirmedUpdates(Rows),
    /// A committed scalar update derived from a writer shape observed at `origin`.
    /// Only a matching sample from that same writer can qualify it.
    PendingUpdate {
        /// Main table reported by the writer's update hook.
        table: String,
        /// Row identifier reported by that hook.
        id: i64,
        /// Writer's data version when it established the table's key layout.
        origin: i64,
    },
    /// A union of committed rows, still awaiting confirmation of their common origin.
    PendingUpdates {
        /// Physical keys from at least two distinct updates.
        rows: Rows,
        /// Version of the same writer when it established their key layouts.
        origin: i64,
    },
}

impl Changes {
    /// Coalesces pending work without retaining an unbounded list of changes.
    pub(crate) fn merge(&mut self, next: Self) {
        if matches!(self, Self::All) || matches!(next, Self::None) {
            return;
        }
        if matches!(self, Self::None) {
            *self = next;
            return;
        }
        match next {
            Self::PendingUpdate { table, id, origin } => self.add_row(table, id, origin),
            Self::PendingUpdates { rows, origin } => {
                for (table, id) in rows.0 {
                    self.add_row(table, id, origin);
                    if matches!(self, Self::All) {
                        break;
                    }
                }
            }
            // Confirmed cuts no longer carry an origin and cannot be united.
            _ => *self = Self::All,
        }
    }

    /// Adds one tentative key without allocating a set for a single row or its repeats.
    fn add_row(&mut self, mut table: String, id: i64, origin: i64) {
        match self {
            Self::PendingUpdate {
                table: first,
                id: first_id,
                origin: first_origin,
            } if *first_origin == origin => {
                if *first_id == id && first.eq_ignore_ascii_case(&table) {
                    return;
                }
                first.make_ascii_lowercase();
                table.make_ascii_lowercase();
                let rows = Rows(BTreeSet::from([
                    (std::mem::take(first), *first_id),
                    (table, id),
                ]));
                *self = Self::PendingUpdates { rows, origin };
            }
            Self::PendingUpdates {
                rows,
                origin: first,
            } if *first == origin => {
                table.make_ascii_lowercase();
                let row = (table, id);
                if rows.0.len() == ROW_LIMIT {
                    if !rows.0.contains(&row) {
                        *self = Self::All;
                    }
                } else {
                    rows.0.insert(row);
                }
            }
            _ => *self = Self::All,
        }
    }

    /// Whether the original writer still needs to confirm these physical keys.
    pub(crate) fn is_pending(&self) -> bool {
        matches!(
            self,
            Self::PendingUpdate { .. } | Self::PendingUpdates { .. }
        )
    }

    /// A read is disjoint only when it excludes every row of a confirmed cut.
    pub(crate) fn confirmed_disjoint(
        &self,
        mut excludes: impl FnMut(&str, i64) -> bool,
    ) -> Option<bool> {
        match self {
            Self::ConfirmedUpdate { table, id } => Some(excludes(table, *id)),
            Self::ConfirmedUpdates(rows) => {
                Some(rows.0.iter().all(|(table, id)| excludes(table, *id)))
            }
            _ => None,
        }
    }

    /// Consumes the writer receipt after the registry confirms its own baseline.
    pub(crate) fn confirmed(self, writer_version: i64) -> Option<Self> {
        match self {
            Self::PendingUpdate { table, id, origin } if origin == writer_version => {
                Some(Self::ConfirmedUpdate { table, id })
            }
            Self::PendingUpdates { rows, origin } if origin == writer_version => {
                Some(Self::ConfirmedUpdates(rows))
            }
            _ => None,
        }
    }
}
