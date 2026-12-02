//! Runs a live join against the packaged SQLite engine without a Store or Tokio.

mod editor;
#[cfg(feature = "json")]
mod json_relation;
#[cfg(feature = "json")]
mod json_storage;
mod url_storage;

use std::error::Error;
use std::sync::Arc;

use database::{
    Database, QueryFamily, QueryState, WriteError,
    diesel::{self, connection::SimpleConnection, prelude::*, result::Error::RollbackTransaction},
    diesel_migrations::{self, EmbeddedMigrations, embed_migrations},
};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

diesel::table! {
    lists (id) {
        id -> Integer,
        title -> Text,
    }
}

diesel::table! {
    cards (id) {
        id -> Integer,
        list_id -> Integer,
    }
}

diesel::joinable!(cards -> lists (list_id));
diesel::allow_tables_to_appear_in_same_query!(lists, cards);

fn main() -> Result<(), Box<dyn Error>> {
    futures_executor::block_on(async {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cards.sqlite");
        let db = Database::builder(&path)
            .create_if_missing(true)
            .migrations(MIGRATIONS)
            .open()
            .await?;
        editor::exercise(&db).await?;
        url_storage::exercise(&db, &path).await?;
        #[cfg(feature = "json")]
        json_storage::exercise(&db, &path).await?;
        #[cfg(feature = "json")]
        json_relation::exercise(&db).await?;
        db.write(|conn| {
            conn.batch_execute(
                "INSERT INTO lists VALUES(1, 'Home'); INSERT INTO cards VALUES(7, 1)",
            )
        })
        .await?;

        let title: Option<String> = db.read(database::by_key(lists::title, 1)).await?;
        let id: Option<i32> = db.read(database::by_key(lists::id, 1)).await?;
        assert_eq!(title.as_deref(), Some("Home"));
        assert_eq!(id, Some(1));

        let list_cards = QueryFamily::new(|list: &i32, conn| {
            Ok(cards::table
                .inner_join(lists::table)
                .filter(cards::list_id.eq(*list))
                .order(cards::id)
                .select((cards::id, lists::title))
                .load::<(i32, String)>(conn)?)
        });
        let initial = vec![(7, "Home".to_owned())];
        assert_eq!(db.read(list_cards.bind(1)).await?, initial);
        assert!(db.read(list_cards.bind(2)).await?.is_empty());
        let mut first = db.observe(list_cards.bind(1)).await?;
        let mut second = db.observe(list_cards.bind(1)).await?;
        let ready = QueryState::Ready(Arc::new(initial));
        assert_eq!(first.next().await, Some(ready.clone()));
        assert_eq!(second.next().await, Some(ready));

        db.write(|conn| conn.batch_execute("UPDATE lists SET title = 'Garden' WHERE id = 1"))
            .await?;
        let renamed = QueryState::Ready(Arc::new(vec![(7, "Garden".to_owned())]));
        assert_eq!(first.next().await, Some(renamed.clone()));
        assert_eq!(second.next().await, Some(renamed));
        drop(first);

        let rejected = db
            .write(|conn| {
                conn.batch_execute("DELETE FROM cards")?;
                Err::<(), _>(RollbackTransaction)
            })
            .await;
        assert!(matches!(
            rejected,
            Err(WriteError::Rejected(RollbackTransaction))
        ));
        assert_eq!(
            db.read(list_cards.bind(1)).await?,
            [(7, "Garden".to_owned())]
        );

        db.write(|conn| conn.batch_execute("INSERT INTO cards VALUES(9, 1)"))
            .await?;
        let final_rows = Arc::new(vec![(7, "Garden".to_owned()), (9, "Garden".to_owned())]);
        assert_eq!(
            second.next().await,
            Some(QueryState::Ready(Arc::clone(&final_rows)))
        );
        db.close().await?;
        assert_eq!(
            second.next().await,
            Some(QueryState::Closed(None, Some(Arc::clone(&final_rows))))
        );
        assert_eq!(second.next().await, None);

        let reopened = Database::builder(&path)
            .migrations(MIGRATIONS)
            .open()
            .await?;
        assert_eq!(
            &reopened.read(list_cards.bind(1)).await?,
            final_rows.as_ref()
        );
        reopened.close().await?;

        // Use fresh, dedicated connections after migrations have finished.
        let tracked = Database::builder(&path)
            .track_keyed_updates()
            .open()
            .await?;
        let mut title = tracked.observe(database::by_key(lists::title, 1)).await?;
        assert_eq!(
            title.next().await,
            Some(QueryState::Ready(Arc::new(Some("Garden".to_owned()))))
        );
        let rename = diesel::update(lists::table.find(1)).set(lists::title.eq("Studio"));
        assert_eq!(tracked.execute_statement(rename).await?, 1);
        assert_eq!(
            title.next().await,
            Some(QueryState::Ready(Arc::new(Some("Studio".to_owned()))))
        );
        tracked.close().await?;
        Ok(())
    })
}
