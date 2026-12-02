//! Borrows one member from each answer published by a live field.

use std::{fmt, sync::Arc};

use super::{FieldReader, FieldState};
use crate::{Error, QueryState};

/// Reads one member without exposing the rest of the query result.
///
/// A reader follows the parent field through replacement, failure, and closure.
/// It uses the same query and starts no worker. Each clone has its own unread position.
pub struct MemberReader<Root, Member: ?Sized> {
    /// Tracks notifications from the same binding as the parent reader.
    reader: FieldReader<Root>,
    /// Borrows a member for exactly as long as the result that contains it.
    get: fn(&Root) -> &Member,
}

/// Owns one parent snapshot and exposes only its selected member.
///
/// Keep this snapshot while you use a borrowed member. Replacing the query
/// or dropping the field cannot change a saved snapshot or its value.
pub struct MemberSnapshot<Root, Member: ?Sized> {
    /// Holds the immutable answer, independent of the lifetime of the observation.
    state: FieldState<Root>,
    /// Supplies the display value only when this snapshot has no successful answer.
    initial: Option<Arc<Root>>,
    /// Selects the same member from a successful answer or an initial value.
    get: fn(&Root) -> &Member,
}

/// Describes the binding or query outcome associated with a member snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberStatus<'a> {
    /// No query is selected.
    Idle,
    /// A replacement query is registering.
    Loading,
    /// The database could not register the query.
    RegistrationFailed(&'a Error),
    /// The current query returned an answer.
    Ready,
    /// The query or its change monitor failed.
    Failed(&'a Error),
    /// The database closed, optionally with an error.
    Closed(Option<&'a Error>),
}

impl<Root> FieldReader<Root> {
    /// Creates an independent reader for one borrowed member of the query result.
    ///
    /// Pass a function or a non-capturing closure. It receives an immutable
    /// snapshot, not the database. Select a field or slice; do not read mutable
    /// application state. A sibling's change can wake the member reader even
    /// when the selected member is unchanged.
    ///
    /// # Examples
    ///
    /// ```
    /// use rca_sqlite::{LiveField, MemberReader, MemberStatus};
    ///
    /// struct Headline { title: String, views: u64 }
    ///
    /// fn show_title(reader: &MemberReader<Headline, str>) {
    ///     let saved = reader.snapshot();
    ///     assert_eq!(saved.status(), MemberStatus::Idle);
    ///     assert_eq!(saved.value(), Some("Loading headlines"));
    ///     assert!(saved.last_good().is_none());
    /// }
    ///
    /// let field = LiveField::with_initial(Headline {
    ///     title: "Loading headlines".into(),
    ///     views: 0,
    /// });
    /// show_title(&field.reader().project(|headline| headline.title.as_str()));
    /// ```
    #[must_use]
    pub fn project<Member: ?Sized>(&self, get: fn(&Root) -> &Member) -> MemberReader<Root, Member> {
        MemberReader {
            reader: self.clone(),
            get,
        }
    }
}

impl<Root, Member: ?Sized> MemberReader<Root, Member> {
    /// Reads the current member without advancing this reader.
    #[must_use]
    pub fn snapshot(&self) -> MemberSnapshot<Root, Member> {
        self.projected(self.reader.snapshot())
    }

    /// Awaits the next parent binding or publication without starting another query.
    ///
    /// A slow reader can miss intermediate states. Dropping this reader does
    /// not stop the field or its other readers.
    pub async fn next(&mut self) -> Option<MemberSnapshot<Root, Member>> {
        let state = self.reader.next().await?;
        Some(self.projected(state))
    }

    /// Keeps the initial answer only if this snapshot has no last good value.
    fn projected(&self, state: FieldState<Root>) -> MemberSnapshot<Root, Member> {
        let initial = if state.last_good().is_none() {
            self.reader.shared.initial.clone()
        } else {
            None
        };
        MemberSnapshot {
            state,
            initial,
            get: self.get,
        }
    }
}

impl<Root, Member: ?Sized> Clone for MemberReader<Root, Member> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
            get: self.get,
        }
    }
}

impl<Root, Member: ?Sized> fmt::Debug for MemberReader<Root, Member> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemberReader").finish_non_exhaustive()
    }
}

impl<Root, Member: ?Sized> MemberSnapshot<Root, Member> {
    /// Reports whether the field is idle, loading, ready, failed, or closed.
    #[must_use]
    pub fn status(&self) -> MemberStatus<'_> {
        match &self.state {
            FieldState::Idle => MemberStatus::Idle,
            FieldState::Loading => MemberStatus::Loading,
            FieldState::RegistrationFailed(error) => MemberStatus::RegistrationFailed(error),
            FieldState::Observed(QueryState::Ready(_)) => MemberStatus::Ready,
            FieldState::Observed(QueryState::Failed(error, _)) => MemberStatus::Failed(error),
            FieldState::Observed(QueryState::Closed(error, _)) => {
                MemberStatus::Closed(error.as_ref())
            }
        }
    }

    /// Borrows the member from the last successful result, excluding any initial value.
    #[must_use]
    pub fn last_good(&self) -> Option<&Member> {
        self.state.last_good().map(|root| (self.get)(root))
    }

    /// Borrows the last good member, or the initial member when no good result exists.
    #[must_use]
    pub fn value(&self) -> Option<&Member> {
        self.last_good()
            .or_else(|| self.initial.as_deref().map(self.get))
    }
}

impl<Root, Member: ?Sized> fmt::Debug for MemberSnapshot<Root, Member> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemberSnapshot")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}
