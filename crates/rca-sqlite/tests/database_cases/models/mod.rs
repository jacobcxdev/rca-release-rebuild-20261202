//! Maps application models, drafts, and keys to installed table layouts.

#[cfg(feature = "derive")]
mod codec;
#[cfg(feature = "derive")]
mod draft_mapping;
mod drafts;
mod enum_columns;
mod keys;
mod lazy_drafts;
mod projection;
