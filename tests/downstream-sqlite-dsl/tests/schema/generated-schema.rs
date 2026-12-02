// @generated automatically by Diesel CLI.

diesel::table! {
    entries (id) {
        id -> Integer,
        #[sql_name = "display.title-v1"]
        display_title_v1 -> Text,
        note -> Text,
        payload -> Text,
    }
}
