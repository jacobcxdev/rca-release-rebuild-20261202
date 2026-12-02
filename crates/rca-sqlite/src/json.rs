//! Selects parts of a JSON or JSONB column by their Rust model fields.
//!
//! Use ordinary serde derives for storage. [`JsonFields`] supplies member
//! names and types for named structs and externally tagged newtype variants.
//! A unit variant has no payload path. The derive supports an explicit
//! `#[serde(rename = "...")]` but rejects custom field codecs, flattening,
//! and container-wide naming policies. It cannot
//! check a handwritten serialiser or enforce the schema of existing documents.
//! Diesel supplies SQLite's other JSON functions and storage codecs.
//!
//! Applications can declare SQLite's JSON row relations as Diesel views. The
//! declaration must match the document and element kinds selected by the query.
//! For an array, a textual dictionary key cannot filter its integer index:
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, prelude::*};
//! diesel::view! { #[sql_name = "json_each"] items { key -> BigInt, value -> Text, } }
//! let _ = items::key.eq("dictionary-key");
//! ```
//!
//! For a JSONB object containing nested objects, the binary element is not a string:
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, prelude::*};
//! diesel::view! { #[sql_name = "jsonb_each"] members { key -> Text, value -> Binary, } }
//! fn values(conn: &mut SqliteConnection) -> QueryResult<Vec<String>> {
//!     members::view.select(members::value).load(conn)
//! }
//! ```

use std::{fmt::Write as _, marker::PhantomData, num::NonZeroUsize};

use serde::Serialize;

mod edits;
mod selection;
mod storage;
pub use edits::{array_insert, array_insert_binary};
#[doc(inline)]
pub use rca_macros::JsonFields;
pub use selection::{Document, ModelValue, Selection};
pub use storage::{Decoded, to_jsonb};

/// One field's encoded object key and Rust value type.
#[derive(Debug)]
pub struct Member<Owner, Value> {
    /// The object key as it appears in the stored JSON.
    name: &'static str,
    /// Links the key to its owning model and field type without storing either.
    model: PhantomData<fn(Owner) -> Value>,
}

impl<Owner, Value> Copy for Member<Owner, Value> {}

impl<Owner, Value> Clone for Member<Owner, Value> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Owner, Value> Member<Owner, Value> {
    /// Declares a key for a custom representation. Prefer a derived member:
    /// the caller of this constructor is responsible for the name and type.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            model: PhantomData,
        }
    }

    /// Returns the encoded object key, for example for `json_object`.
    #[must_use]
    pub const fn key(&self) -> &'static str {
        self.name
    }

    /// Starts a path from this member's enclosing model.
    #[must_use]
    pub fn path(self) -> Path<Owner, Value> {
        Path::root().field(self)
    }
}

/// A bound SQLite JSON path whose result belongs to one model.
#[derive(Debug, Clone)]
pub struct Path<Root, Value> {
    /// The SQLite path to bind as text in the query.
    path: String,
    /// Links the document and selected value types without storing either.
    model: PhantomData<fn(Root) -> Value>,
}

impl<Model> Path<Model, Model> {
    /// Selects the document itself.
    #[must_use]
    pub fn root() -> Self {
        Self {
            path: "$".into(),
            model: PhantomData,
        }
    }
}

impl<Root, Value> Path<Root, Value> {
    /// Selects a declared field of the current value.
    ///
    /// A field on a different model cannot be appended:
    ///
    /// ```compile_fail,E0308
    /// use rca_sqlite::json::JsonFields;
    /// #[derive(JsonFields)] struct Job { title: String }
    /// #[derive(JsonFields)] struct Owner { name: String }
    /// let _ = Job::JSON_TITLE.path().field(Owner::JSON_NAME);
    /// ```
    #[must_use]
    pub fn field<Child>(mut self, member: Member<Value, Child>) -> Path<Root, Child> {
        self.path.push('.');
        self.path
            .push_str(&serde_json::Value::String(member.name.into()).to_string());
        self.retype()
    }

    /// Borrows the full path as a value to bind to Diesel's JSON functions.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.path
    }

    /// Serialises a value of the selected member's type for a JSON edit.
    ///
    /// # Errors
    ///
    /// Returns the original serde error if the value cannot be represented.
    ///
    /// ```compile_fail,E0308
    /// use rca_sqlite::json::JsonFields;
    /// #[derive(JsonFields)] struct Job { title: String }
    /// let _ = Job::JSON_TITLE.path().encode(&42);
    /// ```
    pub fn encode(&self, value: &Value) -> serde_json::Result<serde_json::Value>
    where
        Value: Serialize,
    {
        serde_json::to_value(value)
    }

    /// Carries a path unchanged across a type-directed traversal.
    fn retype<Next>(self) -> Path<Root, Next> {
        Path {
            path: self.path,
            model: PhantomData,
        }
    }
}

impl<Root, Value> Path<Root, Option<Value>> {
    /// Traverses the optional value. A missing or null parent has no children.
    #[must_use]
    pub fn present(self) -> Path<Root, Value> {
        self.retype()
    }
}

impl<Root, Value> Path<Root, Vec<Value>> {
    /// Selects a zero-based element. An out-of-range index has no result.
    #[must_use]
    pub fn index(mut self, index: usize) -> Path<Root, Value> {
        write!(self.path, "[{index}]").expect("formatting an index into a String cannot fail");
        self.retype()
    }

    /// Selects an element counted from the end; one selects the last element.
    #[must_use]
    pub fn index_from_end(mut self, offset: NonZeroUsize) -> Path<Root, Value> {
        write!(self.path, "[#-{offset}]").expect("formatting an index into a String cannot fail");
        self.retype()
    }
}
