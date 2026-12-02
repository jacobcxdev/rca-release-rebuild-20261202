//! Stores typed values and lazy defaults for one dependency environment.

use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use crate::defaults::RegistrationRejection;
use crate::{
    DependencyDefaultPolicy, DependencyDefaults, DependencyPreparationError,
    DependencyRegistrationError,
};

/// Defines one typed dependency and its live, test and preview defaults.
pub trait DependencyKey: Send + Sync + 'static {
    /// Value stored for this key.
    type Value: Send + Sync + 'static;

    /// Creates this dependency's live value, when its interface owns a provider.
    ///
    /// Interface-only keys may omit this method and register owned constructors
    /// with [`DependencyValues::register_defaults`] instead.
    ///
    /// # Panics
    /// The default implementation names the missing dependency and panics.
    #[must_use]
    fn live_value() -> Self::Value {
        panic!(
            "missing live dependency `{}`; inject a value or register live defaults",
            std::any::type_name::<Self>()
        );
    }

    /// Creates this dependency's deterministic test default.
    ///
    /// `TestStore` calls this only when no explicit value applies. Override it for
    /// reusable deterministic defaults, or inject a value into each test store.
    /// Production stores do not call this method implicitly.
    ///
    /// # Panics
    ///
    /// The default implementation panics to prevent accidental live I/O in tests.
    #[must_use]
    fn test_value() -> Self::Value {
        panic!(
            "missing test dependency `{}`; inject a value or implement DependencyKey::test_value",
            std::any::type_name::<Self>()
        );
    }

    /// Creates this dependency's preview value, defaulting to its test value.
    ///
    /// Preview never falls back to the live default.
    ///
    /// # Panics
    /// Propagates the selected test default's panic when not overridden.
    #[must_use]
    fn preview_value() -> Self::Value {
        Self::test_value()
    }
}

/// Stores typed dependencies in an owned environment, with or without a Store.
///
/// Each clone keeps its own override map, cache, and lookup history.
/// The clones share existing values and registered constructors.
/// If a key has no cached default at the time of the clone, each copy calls its
/// factory separately when it needs that default.
/// [`Self::reset_cache`] does not revoke a client that a running effect already owns.
///
/// This cache stores dependency defaults for one environment. A shared storage cache
/// serves a different purpose: it shares a value by resource key across callers.
///
/// Values must be thread-safe even when the environment belongs to a local store.
/// No global or thread-local environment participates in lookup.
///
/// # Examples
///
/// ```
/// # use rca_dependencies as rca;
/// use rca::{DependencyKey, DependencyValues};
///
/// struct RetryLimit;
/// impl DependencyKey for RetryLimit {
///     type Value = usize;
///     fn live_value() -> usize { 3 }
/// }
///
/// let mut defaults = DependencyValues::new();
/// let mut customised = defaults.overriding::<RetryLimit>(5);
/// assert_eq!(*defaults.get_or_insert::<RetryLimit>(), 3);
/// assert_eq!(*customised.get_or_insert::<RetryLimit>(), 5);
/// ```
#[derive(Clone, Default)]
pub struct DependencyValues {
    /// Holds explicit store overrides, which mask cached and registered defaults.
    values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
    /// Holds successful factory results until replacement or an explicit reset.
    default_values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
    /// Holds each key's owned constructor bundle, erased as `DependencyDefaults<K>`.
    defaults: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
    /// Selects a constructor only when no explicit value or cached default applies.
    policy: DependencyDefaultPolicy,
    /// Closes preparation when `get_or_insert` first runs.
    used: bool,
    /// Closes registration for attempted defaults, including factories that panic.
    attempted_defaults: HashSet<TypeId>,
    /// Masks every reduction lookup tier with deterministic test values.
    #[cfg(feature = "test-util")]
    test_values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl DependencyValues {
    /// Creates an empty dependency environment.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty environment with an explicitly selected default policy.
    #[must_use]
    pub fn for_policy(policy: DependencyDefaultPolicy) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }

    /// Prepares this owned environment before its first lookup.
    ///
    /// The callback may register defaults and set overrides without running factories.
    /// Repeated preparation is permitted until any `get_or_insert` lookup, including
    /// an overridden lookup or a failed factory. Lookup within the callback also ends
    /// preparation eligibility. Overrides remain mutable afterwards; registration
    /// freezes per key only when its default is attempted. This is not transactional:
    /// callback results and partial mutations are retained, including during unwinding.
    ///
    /// # Errors
    /// Returns an error without invoking the callback after this environment was used.
    ///
    /// # Panics
    /// Propagates callback panics.
    pub fn prepare<R>(
        &mut self,
        update: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, DependencyPreparationError> {
        if self.used {
            return Err(DependencyPreparationError::new());
        }
        Ok(update(self))
    }

    /// Clears only this environment's cached defaults.
    ///
    /// Registrations, explicit overrides, policy, and lookup history stay in place.
    /// The next lookup without an override calls the selected factory again.
    /// Other copies of this environment keep their cached values.
    /// Reset does not revoke existing handles, clear external storage, or wait for backend work to stop.
    /// A factory can return the same endpoint again. Dropping the last owner runs the value's destructor.
    ///
    /// # Panics
    /// Propagates cached value destructor panics.
    pub fn reset_cache(&mut self) {
        self.default_values.clear();
    }

    /// Registers owned lazy defaults without replacing existing registrations or caches.
    ///
    /// Explicit overrides, including `None`, retain precedence and do not prevent
    /// registration. Register before the first default attempt for this key. No
    /// constructors run here. For the lookup order and key-level fallbacks, see
    /// [`DependencyDefaults`].
    ///
    /// # Errors
    /// Returns the submitted bundle when the key is already registered or its
    /// default has already been attempted, including a failed factory. Reset and
    /// explicit replacement do not reopen registration. Other keys remain eligible.
    /// Existing environment state is unchanged.
    pub fn register_defaults<K: DependencyKey>(
        &mut self,
        defaults: DependencyDefaults<K>,
    ) -> Result<(), DependencyRegistrationError<K>> {
        let key = TypeId::of::<K>();
        let rejection = if self.defaults.contains_key(&key) {
            Some(RegistrationRejection::Duplicate)
        } else if self.attempted_defaults.contains(&key) {
            Some(RegistrationRejection::Initialized)
        } else {
            None
        };
        if let Some(reason) = rejection {
            return Err(DependencyRegistrationError::new(defaults, reason));
        }
        self.defaults.insert(key, Arc::new(defaults));
        Ok(())
    }

    /// Sets a dependency value.
    ///
    /// Removes this key's cached default without changing its registration or lookup
    /// history. Other environment clones retain their own values and cache entries.
    /// Replacement is not transactional: cached values are dropped before insertion.
    ///
    /// # Panics
    /// Propagates value destructor panics when replacement releases the final owner.
    pub fn set<K: DependencyKey>(&mut self, value: K::Value) {
        let key = TypeId::of::<K>();
        self.default_values.remove(&key);
        self.values.insert(key, Arc::new(value));
    }

    /// Sets a highest-priority dependency for deterministic test stores.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn set_test<K: DependencyKey>(&mut self, value: K::Value) {
        self.test_values.insert(TypeId::of::<K>(), Arc::new(value));
    }

    /// Checks the test tier before a reduction borrows its other lookup tiers.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn has_test<K: DependencyKey>(&self) -> bool {
        self.test_values.contains_key(&TypeId::of::<K>())
    }

    /// Borrows a test value after the reduction checks its presence.
    ///
    /// # Panics
    /// Panics if the caller has not set the key.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_value<K: DependencyKey>(&self) -> &K::Value {
        self.test_values
            .get(&TypeId::of::<K>())
            .expect("dependency was present")
            .downcast_ref::<K::Value>()
            .expect("dependency key must retain one value type")
    }

    /// Selects test defaults, discarding cached values only when the policy changes.
    ///
    /// Explicit overrides, registrations and lookup history remain unchanged.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn use_test_defaults(&mut self) {
        if self.policy != DependencyDefaultPolicy::Test {
            self.default_values.clear();
            self.policy = DependencyDefaultPolicy::Test;
        }
    }

    /// Clones this environment and overrides one value.
    #[must_use]
    pub fn overriding<K: DependencyKey>(&self, value: K::Value) -> Self {
        let mut overridden = self.clone();
        overridden.set::<K>(value);
        overridden
    }

    /// Returns a value, creating the environment's default once when absent.
    ///
    /// New environments use live defaults; [`Self::for_policy`] selects a policy.
    /// `TestStore` selects test defaults after importing an environment, discarding
    /// cached defaults from another policy but retaining explicit overrides.
    /// Cloning an environment shares already-created values and constructor handles.
    /// Failed factories leave no cached value, so later lookups retry them. Both
    /// preparation and registration for that key remain closed after a failed attempt.
    /// [`Self::reset_cache`] discards successful defaults without clearing that history.
    ///
    /// # Panics
    ///
    /// Panics if the selected default factory panics or RCA's typed-key invariant is violated.
    pub fn get_or_insert<K: DependencyKey>(&mut self) -> &K::Value {
        self.used = true;
        if let Some(value) = self.values.get(&TypeId::of::<K>()) {
            return value
                .downcast_ref::<K::Value>()
                .expect("dependency key must retain one value type");
        }
        let policy = self.policy;
        let defaults = &self.defaults;
        let attempted_defaults = &mut self.attempted_defaults;
        self.default_values
            .entry(TypeId::of::<K>())
            .or_insert_with(|| {
                attempted_defaults.insert(TypeId::of::<K>());
                let value = if let Some(defaults) = defaults.get(&TypeId::of::<K>()) {
                    defaults
                        .downcast_ref::<DependencyDefaults<K>>()
                        .expect("dependency key must retain one default bundle type")
                        .create(policy)
                } else {
                    match policy {
                        DependencyDefaultPolicy::Live => K::live_value(),
                        DependencyDefaultPolicy::Test => K::test_value(),
                        DependencyDefaultPolicy::Preview => K::preview_value(),
                    }
                };
                Arc::new(value)
            })
            .downcast_ref::<K::Value>()
            .expect("dependency key must retain one value type")
    }
}

impl fmt::Debug for DependencyValues {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("DependencyValues");
        debug.field("len", &self.values.len());
        debug.field("default_len", &self.default_values.len());
        debug.field("defaults_len", &self.defaults.len());
        debug.field("policy", &self.policy);
        debug.field("used", &self.used);
        debug.field("attempted_defaults_len", &self.attempted_defaults.len());
        #[cfg(feature = "test-util")]
        debug.field("test_len", &self.test_values.len());
        debug.finish()
    }
}
