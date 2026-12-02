//! Rejects ambiguous table and field mappings before Diesel can issue a write.

use rca_macros::Draft;

#[derive(Draft)]
struct Tuple(i32);

#[derive(Draft)]
struct UnnamedDraft {
    id: i32,
}

#[derive(Draft)]
#[draft(name = NoTableDraft)]
struct NoTable {
    id: i32,
}

#[derive(Draft)]
#[draft(name = RepeatedDraft, changeset, changeset)]
struct Repeated {
    id: i32,
}

#[derive(Draft)]
#[draft(name = AmbiguousDraft)]
#[diesel(table_name = lists, table_name = reminders)]
struct Ambiguous {
    id: i32,
}

#[derive(Draft)]
#[draft(name = NoColumnsDraft)]
#[diesel(table_name = reminders)]
struct NoColumns {
    #[draft(skip)]
    id: i32,
}

#[derive(Draft)]
#[draft(name = ConflictingDraft)]
#[diesel(table_name = reminders)]
struct Conflicting {
    #[draft(default, skip)]
    title: String,
}

#[derive(Draft)]
#[draft(name = ComputedDraft)]
#[diesel(table_name = reminders)]
struct Computed {
    #[diesel(select_expression = reminders::title)]
    label: String,
}

#[derive(Draft)]
#[draft(name = WrongNullDraft)]
#[diesel(table_name = reminders)]
struct WrongNull {
    #[draft(default)]
    #[diesel(treat_none_as_null = true)]
    title: Option<String>,
}

#[derive(Draft)]
#[draft()]
struct EmptyOptions {
    id: i32,
}

#[derive(Draft)]
#[draft(name = First, name = Second)]
struct DuplicateName {
    id: i32,
}

#[derive(Draft)]
#[draft(name = SameName)]
struct SameName {
    id: i32,
}

#[derive(Draft)]
#[draft(rename = Invalid)]
struct UnknownOption {
    id: i32,
}

#[derive(Draft)]
#[draft(name)]
struct MissingNameValue {
    id: i32,
}

#[derive(Draft)]
#[draft(name = 5)]
struct InvalidName {
    id: i32,
}

#[derive(Draft)]
#[draft(name = UnknownFieldDraft)]
#[diesel(table_name = reminders)]
struct UnknownField {
    #[draft(changeset)]
    title: String,
}

#[derive(Draft)]
#[draft(name = DuplicateFieldDraft)]
#[diesel(table_name = reminders)]
struct DuplicateField {
    #[draft(skip, skip)]
    title: String,
}

#[derive(Draft)]
#[draft(name = InvalidCodecDraft)]
#[diesel(table_name = reminders)]
struct InvalidCodec {
    #[draft(default)]
    #[diesel(serialize_as = String)]
    title: String,
}

#[derive(Draft)]
#[draft]
struct BareOptions {
    id: i32,
}

#[derive(Draft)]
#[draft(name = MissingTableEqualsDraft)]
#[diesel(table_name: reminders)]
struct MissingTableEquals {
    id: i32,
}

#[derive(Draft)]
#[draft(name = MissingColumnEqualsDraft)]
#[diesel(table_name = reminders)]
struct MissingColumnEquals {
    #[diesel(column_name: title)]
    label: String,
}

#[derive(Draft)]
#[draft(name = NonIdentifierDraft)]
#[diesel(table_name = reminders)]
struct NonIdentifier {
    #[diesel(column_name = "task label")]
    label: String,
}

fn main() {}
