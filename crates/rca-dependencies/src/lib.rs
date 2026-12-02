#![deny(rustdoc::broken_intra_doc_links)]
#![forbid(unsafe_code)]

//! Supplies typed dependencies without a Store or an async runtime.
//!
//! Define a [`DependencyKey`](trait@DependencyKey) for each service or configuration value.
//! Keep the keys and defaults in an owned [`DependencyValues`] environment.
//! A value set by the caller takes precedence over its default.
//! Use [`DependencyValues::scope`] to override values without changing the parent.
//!
//! Enable `macros` for the `DependencyKey` and `DependencyClient` derives.
//! Enable `test-util` for seeded random bytes in tests.
//! A test policy works without either feature.
//!
//! The API examples also apply to the RCA application crate. To run them with
//! this crate alone, add `use rca_dependencies as rca;` before the example.
//!
//! # Examples
//!
//! ```
//! use rca_dependencies::{DependencyDefaultPolicy, DependencyKey, DependencyValues};
//!
//! struct Port;
//! impl DependencyKey for Port {
//!     type Value = u16;
//!     fn test_value() -> u16 { 8080 }
//! }
//!
//! let mut settings = DependencyValues::for_policy(DependencyDefaultPolicy::Test);
//! assert_eq!(*settings.get_or_insert::<Port>(), 8080);
//! ```

#[cfg(feature = "macros")]
extern crate self as rca_dependencies;

mod application;
mod defaults;
mod fixture;
mod preparation;
mod values;

#[doc(inline)]
pub use application::{ApplicationIds, CivilData, RandomBytes, WallTime};
#[doc(inline)]
pub use defaults::{DependencyDefaultPolicy, DependencyDefaults, DependencyRegistrationError};
#[doc(inline)]
pub use fixture::{DependencyMockMismatch, try_dependency_mock};
#[doc(inline)]
pub use preparation::DependencyPreparationError;
#[cfg(feature = "macros")]
#[doc(inline)]
pub use rca_macros::{__RcaStandaloneDependencyKey as DependencyKey, DependencyClient};
#[doc(inline)]
pub use values::{DependencyKey, DependencyValues};

/// Exports only the trait for the RCA core, regardless of Cargo feature unification.
#[doc(hidden)]
pub mod __private {
    pub use crate::values::DependencyKey;
}
