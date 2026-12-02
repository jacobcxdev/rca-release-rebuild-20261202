#![deny(rustdoc::broken_intra_doc_links)]
#![forbid(unsafe_code)]

//! Runs features and effects on a runtime supplied by the application.
//!
//! The examples import these types from the application crate, `rca`.
//! If you depend on `rca-core` directly, add `use rca_core as rca;` before the example.
//!
//! Shared APIs use root imports such as [`Store`], [`Feature`] and [`Runtime`].
//! [`Reducer`] handles synchronous state changes and returns [`Effect`] values.
//! Every reducer is a [`Feature`] automatically. A direct `Feature` implementation
//! can also declare typed [`Task`] values through [`FeatureContext`].
//! Both use the same [`Store::new`] and [`Store::builder`] constructors.
//! [`RootMount`] holds the root feature and its hooks until the Store installs them.
//! Child mounts connect a child feature to its parent's state.
//! Mount reactions receive owned [`ReactionChange`] values and a [`ReactionContext`].
//!
//! [`combine`], [`scope`] and [`for_each`] compose reducers. [`DependencyValues`]
//! supplies their dependencies. [`Observation`] delivers selected committed state,
//! and [`Shared`] gives multiple owners access to shared values.
//!
//! The `local` feature adds owner-thread types under `local` for non-`Send` values.
//! The `diagnostics` feature adds optional inspection under `diagnostics`.
//! The `futures-stream` feature adds stream interoperability to observations.
//! The `test-util` feature adds deterministic test controls, not another runtime.
//! RCA does not install an executor or require a UI framework.

/// Keeps ordinary unit-test items separate from the allocation-test host.
#[cfg(test)]
macro_rules! ordinary_test_items {
    ($($items:tt)*) => { $($items)* };
}

// Rustdoc links cross-crate module re-exports to these declarations.
// Keep them in the emitted crate-root source.
#[cfg(feature = "diagnostics")]
pub mod diagnostics;
#[cfg(feature = "local")]
pub mod local;

// The allocation-test binary shares these declarations without ordinary test items.
include!("crate_items.rs");
