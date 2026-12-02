//! Rejects keys that cannot select the model's declared JSON representation.

use rca_macros::JsonFields;

#[derive(JsonFields)]
#[serde(rename_all = "camelCase")]
struct ChangedShape {
    display_name: String,
}

#[derive(JsonFields)]
struct Flattened {
    #[serde(flatten)]
    attributes: String,
}

#[derive(JsonFields)]
struct RepeatedRename {
    #[serde(rename = "title", rename = "label")]
    name: String,
}

#[derive(JsonFields)]
struct DuplicateKey {
    title: String,
    #[serde(rename = "title")]
    display: String,
}

#[derive(JsonFields)]
enum CustomPayload {
    Detail(#[serde(with = "codec")] String),
}

#[derive(JsonFields)]
enum Pair {
    Values(i32, i32),
}

#[derive(JsonFields)]
struct Tuple(i32);

#[derive(JsonFields)]
enum NoObjectKey {
    Done,
}

#[derive(JsonFields)]
struct RawAttribute {
    #[r#serde(rename = "title")]
    name: String,
}

#[derive(JsonFields)]
struct MissingName {
    #[serde(rename)]
    name: String,
}

#[derive(JsonFields)]
struct NonTextName {
    #[serde(rename = 3)]
    name: String,
}

#[derive(JsonFields)]
enum RenamedTwice {
    #[serde(rename = "value")]
    Number(i32),
    #[serde(rename = "value")]
    Message(String),
}

fn main() {}
