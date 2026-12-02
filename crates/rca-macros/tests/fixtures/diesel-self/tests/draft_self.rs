//! The integration target uses the package library, not the integration crate root.

use diesel::{LibraryDraft, LibraryNote, connection::SimpleConnection, notes, prelude::*};

#[derive(rca_macros::Draft)]
#[diesel(table_name = notes)]
#[draft(name = IntegrationDraft)]
struct IntegrationNote {
    id: i32,
    body: String,
}

#[test]
fn library_and_integration_drafts_insert_through_diesel() -> Result<(), Box<dyn std::error::Error>>
{
    let mut db = SqliteConnection::establish(":memory:")?;
    db.batch_execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")?;
    diesel::insert_into(notes::table)
        .values(LibraryDraft::from(LibraryNote {
            id: 7,
            body: "library".into(),
        }))
        .execute(&mut db)?;
    diesel::insert_into(notes::table)
        .values(IntegrationDraft::from(IntegrationNote {
            id: 3,
            body: "integration".into(),
        }))
        .execute(&mut db)?;
    let stored = diesel::dsl::sql::<diesel::sql_types::Text>(
        "SELECT id || ':' || body FROM notes ORDER BY id",
    )
    .load::<String>(&mut db)?;
    assert_eq!(stored, ["3:integration", "7:library"]);
    Ok(())
}
