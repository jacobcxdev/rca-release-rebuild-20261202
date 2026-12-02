//! Shows unread or finished books through the same live query reader.
//!
//! The unread list updates after a write commits. The same reader then shows finished books.
//! The example uses a temporary database. It does not need a result action or an RCA Store.

use std::{error::Error, io::Write};

use rca_sqlite::{
    Database, FieldReader, FieldState, LiveField, QueryFamily, QueryState,
    diesel::{self, connection::SimpleConnection, prelude::*},
};

diesel::table! {
    books (id) {
        id -> Integer,
        title -> Text,
        finished -> Bool,
    }
}

/// Writes the titles from the next query result.
///
/// # Errors
///
/// Returns an error if the query fails, the reader has no active result, or the output fails.
async fn show(
    output: &mut impl Write,
    label: &str,
    reader: &mut FieldReader<Vec<String>>,
) -> Result<(), Box<dyn Error>> {
    match reader.next().await {
        Some(FieldState::Observed(QueryState::Ready(titles))) => {
            writeln!(output, "{label}: {}", titles.join(", "))?;
            Ok(())
        }
        Some(
            FieldState::RegistrationFailed(error)
            | FieldState::Observed(QueryState::Failed(error, _) | QueryState::Closed(Some(error), _)),
        ) => Err(error.into()),
        _ => Err("expected an active reading list".into()),
    }
}

/// Opens a reading list, finishes one book, and switches the filter.
///
/// # Errors
///
/// Returns database or output errors.
async fn reading_list(mut output: impl Write) -> Result<(), Box<dyn Error>> {
    let db = Database::temporary()
        .migrate(|conn| {
            conn.batch_execute(
                "CREATE TABLE books(id INTEGER PRIMARY KEY, title TEXT NOT NULL, finished BOOLEAN NOT NULL);
                 INSERT INTO books VALUES (1, 'The Odyssey', 0), (2, 'Orlando', 0), (3, 'The Tempest', 1);",
            )
        })
        .open()
        .await?;

    let titles = QueryFamily::new(|finished: &bool, conn| {
        Ok(books::table
            .filter(books::finished.eq(*finished))
            .order(books::id)
            .select(books::title)
            .load::<String>(conn)?)
    });
    let field = LiveField::new();
    let mut reader = field.reader();
    field.replace(&db, titles.bind(false)).await;
    show(&mut output, "Unread", &mut reader).await?;

    db.write(|conn| {
        diesel::update(books::table.find(1))
            .set(books::finished.eq(true))
            .execute(conn)
    })
    .await?;
    show(&mut output, "Unread", &mut reader).await?;

    field.replace(&db, titles.bind(true)).await;
    show(&mut output, "Finished", &mut reader).await?;
    db.close().await?;
    Ok(())
}

/// Prints each list as the reader receives it.
fn main() -> Result<(), Box<dyn Error>> {
    futures_executor::block_on(reading_list(std::io::stdout()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_reader_follows_the_commit_then_the_new_filter() {
        let mut output = Vec::new();
        futures_executor::block_on(super::reading_list(&mut output)).expect("run the reading list");
        assert_eq!(
            output,
            b"Unread: The Odyssey, Orlando\nUnread: Orlando\nFinished: The Odyssey, The Tempest\n"
        );
    }
}
