//! Without `rca-sqlite`, `Draft` needs a direct Diesel dependency. Both routes need a usable crate name.

#[derive(rca_macros::Draft)]
#[draft(name = ReminderDraft)]
#[diesel(table_name = reminders)]
struct Reminder {
    title: String,
}

fn main() {}
