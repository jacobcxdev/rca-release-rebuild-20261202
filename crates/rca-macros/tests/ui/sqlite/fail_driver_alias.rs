//! Five driver macros reject reserved dependency names for either Diesel or the SQLite façade.

#[derive(app_db::query_builder::QueryId)]
pub struct TaskQuery;

app_db::table! {
    tasks (id) {
        id -> Integer,
    }
}

app_db::allow_tables_to_appear_in_same_query!(tasks, reminders);

#[app_db::declare_sql_function]
extern "SQL" {
    fn length(title: Text) -> Integer;
}

#[app_db::dsl::auto_type]
fn selected() -> _ {
    tasks::table
}
