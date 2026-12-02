//! Provides flat and sectioned views of the same ordered query rows.

use std::{collections::HashMap, fmt, hash::Hash, ops::Range};

/// An ordered query result that groups rows by a typed section key.
///
/// In a [`Request`](crate::Request), collect ordered `(key, row)` pairs into
/// this type. Use SQL `ORDER BY` with a tie-breaker if the flat order must be
/// repeatable. Sections appear at the first occurrence of each distinct Rust
/// key, even when a collation interleaves those keys. Within each section,
/// rows keep their flat order. Use
/// `Option<Key>` for a nullable section key and [`Self::unsectioned`] to
/// turn grouping off. Include any grouping choice in the request's identity.
/// To group rows without an intermediate vector, read them with Diesel's
/// `load_iter` and collect the pairs into `QueryResult<Sectioned<_, _>>`.
///
/// Both views borrow one row buffer. A contiguous section needs only a
/// range; a section that resumes later also stores the later row positions.
/// Observing this result with [`Database::observe`](crate::Database::observe)
/// detects changes to either the flat order or the sections.
///
/// # Examples
///
/// ```
/// use rca_sqlite::Sectioned;
///
/// let cards: Sectioned<_, _> = [("home", 12), ("work", 42), ("home", 13)]
///     .into_iter()
///     .collect();
/// assert_eq!(cards.rows(), [12, 42, 13]);
/// let home = cards.section(&"home").unwrap();
/// assert!(home.rows().copied().eq([12, 13]));
/// // Capture the displayed row's ID for a later edit. Section offsets can change.
/// let selected = *cards.sections().nth(1).unwrap().rows().next().unwrap();
/// assert_eq!(selected, 42);
/// ```
#[derive(Debug)]
pub struct Sectioned<K, R> {
    /// Owns each projected row once, in input order.
    rows: Box<[R]>,
    /// Keeps distinct keys in first-appearance order.
    groups: Box<[(K, Positions)]>,
}

/// A section borrowed from a single immutable result.
///
/// Sections compare by key and row values, not by their positions in the flat result.
pub struct Section<'a, K, R> {
    /// Identifies the section independently of any display label.
    key: &'a K,
    /// Borrows the full result so later, interleaved rows remain accessible.
    rows: &'a [R],
    /// Selects this section's rows without copying them.
    positions: &'a Positions,
}

impl<K: fmt::Debug, R> fmt::Debug for Section<'_, K, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Section")
            .field("key", self.key)
            .field(
                "row_count",
                &(self.positions.first.len() + self.positions.later.len()),
            )
            .finish_non_exhaustive()
    }
}

impl<'a, K, R> Section<'a, K, R> {
    /// Returns the key shared by every row in this section.
    #[must_use]
    pub fn key(&self) -> &'a K {
        self.key
    }

    /// Borrows the section's rows in the order returned by the query.
    pub fn rows(&self) -> impl DoubleEndedIterator<Item = &'a R> + use<'a, K, R> {
        self.positions.rows(self.rows)
    }
}

impl<K: PartialEq, R: PartialEq> PartialEq for Section<'_, K, R> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.rows().eq(other.rows())
    }
}

impl<K: Eq, R: Eq> Eq for Section<'_, K, R> {}

/// Records the first contiguous run and any later positions belonging to one key.
#[derive(Debug, PartialEq, Eq)]
struct Positions {
    /// Covers at least the first row where the key occurred.
    first: Range<usize>,
    /// Stays unallocated for an uninterrupted section.
    later: Vec<usize>,
}

impl Positions {
    /// Reads the first run directly, then visits any interleaved positions.
    fn rows<'a, R>(&'a self, rows: &'a [R]) -> impl DoubleEndedIterator<Item = &'a R> {
        rows[self.first.clone()]
            .iter()
            .chain(self.later.iter().map(move |&index| &rows[index]))
    }
}

impl<K: Eq + Hash, R> FromIterator<(K, R)> for Sectioned<K, R> {
    fn from_iter<I: IntoIterator<Item = (K, R)>>(iter: I) -> Self {
        let pairs = iter.into_iter();
        let mut rows = Vec::with_capacity(pairs.size_hint().0);
        let mut groups = HashMap::new();
        for (index, (key, row)) in pairs.enumerate() {
            rows.push(row);
            let positions = groups.entry(key).or_insert_with(|| Positions {
                first: index..index,
                later: Vec::new(),
            });
            if positions.first.end == index {
                positions.first.end += 1;
            } else {
                positions.later.push(index);
            }
        }

        let mut groups: Vec<_> = groups.into_iter().collect();
        groups.sort_unstable_by_key(|(_, positions)| positions.first.start);
        Self {
            rows: rows.into_boxed_slice(),
            groups: groups.into_boxed_slice(),
        }
    }
}

impl<K, R> Sectioned<K, R> {
    /// Keeps the query order without assigning the rows to any section.
    #[must_use]
    pub fn unsectioned(rows: Vec<R>) -> Self {
        Self {
            rows: rows.into_boxed_slice(),
            groups: Box::default(),
        }
    }

    /// Borrows all rows in the original query order.
    #[must_use]
    pub fn rows(&self) -> &[R] {
        &self.rows
    }

    /// Visits sections in the order their keys first occur in the result.
    pub fn sections(
        &self,
    ) -> impl DoubleEndedIterator<Item = Section<'_, K, R>> + ExactSizeIterator {
        self.groups.iter().map(|(key, positions)| Section {
            key,
            rows: &self.rows,
            positions,
        })
    }

    /// Finds a section by scanning keys without reading or copying rows.
    #[must_use]
    pub fn section(&self, key: &K) -> Option<Section<'_, K, R>>
    where
        K: PartialEq,
    {
        self.sections().find(|section| section.key == key)
    }
}

impl<K: PartialEq, R: PartialEq> PartialEq for Sectioned<K, R> {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows
            && (self.groups == other.groups || self.sections().eq(other.sections()))
    }
}

impl<K: Eq, R: Eq> Eq for Sectioned<K, R> {}
