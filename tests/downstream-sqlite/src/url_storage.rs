//! Stores an application's parsed, absolute WHATWG URLs as canonical SQLite TEXT.

use std::{error::Error, path::Path};

use database::{
    Database, ErrorKind, QueryState, ReadResult, Request,
    diesel::{
        self,
        connection::SimpleConnection,
        deserialize::{self, FromSql, FromSqlRow},
        expression::AsExpression,
        prelude::*,
        result::Error::DeserializationError,
        serialize::{self, IsNull, Output, ToSql},
        sql_types::{Binary, Text},
        sqlite::{Sqlite, SqliteType, SqliteValue},
    },
};
use url::{ParseError, Url};

diesel::table! {
    bookmarks (id) {
        id -> Integer,
        address -> Nullable<Text>,
    }
}

#[derive(Debug, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = Text)]
struct Address(Url);

impl ToSql<Text, Sqlite> for Address {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(self.0.as_str());
        Ok(IsNull::No)
    }
}

impl FromSql<Text, Sqlite> for Address {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("expected URL TEXT".into());
        }
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        Ok(Self(Url::parse(&text)?))
    }
}

#[derive(PartialEq, Eq, Hash)]
struct Bookmark(i32);

impl Request for Bookmark {
    type Output = Option<Address>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(bookmarks::table
            .find(self.0)
            .select(bookmarks::address)
            .first(conn)?)
    }
}

pub(super) async fn exercise(db: &Database, path: &Path) -> Result<(), Box<dyn Error>> {
    const CANONICAL: &str = "https://example.org/caf%C3%A9?q=%2F";
    let parsed = Address(Url::parse("HTTPS://EXAMPLE.ORG:443/archive/../café?q=%2F")?);
    db.write(move |conn| {
        conn.batch_execute("CREATE TABLE bookmarks(id INTEGER PRIMARY KEY, address TEXT)")?;
        diesel::insert_into(bookmarks::table)
            .values((bookmarks::id.eq(1), bookmarks::address.eq(Some(parsed))))
            .execute(conn)
    })
    .await?;
    // This connection reads the stored bytes without using the application's URL codec.
    let mut oracle =
        SqliteConnection::establish(path.to_str().ok_or("expected a UTF-8 fixture path")?)?;
    let (class, bytes) = bookmarks::table
        .find(1)
        .select((
            diesel::dsl::sql::<Text>("typeof(address)"),
            diesel::dsl::sql::<Binary>("CAST(address AS BLOB)"),
        ))
        .first::<(String, Vec<u8>)>(&mut oracle)?;
    assert_eq!(
        (class.as_str(), bytes.as_slice()),
        ("text", CANONICAL.as_bytes())
    );

    let mut live = db.observe(Bookmark(1)).await?;
    let Some(QueryState::Ready(original)) = live.next().await else {
        panic!("expected the stored URL");
    };
    assert_eq!(original.as_ref().as_ref().unwrap().0.as_str(), CANONICAL);
    db.write(|conn| {
        diesel::update(bookmarks::table.find(1))
            .set(bookmarks::address.eq("../relative"))
            .execute(conn)
    })
    .await?;
    let Some(QueryState::Failed(error, Some(previous))) = live.next().await else {
        panic!("expected a rejected relative URL, not an absent address");
    };
    assert_eq!(previous, original);
    assert_eq!(error.kind(), ErrorKind::Query);
    let Some(DeserializationError(field)) = error
        .source()
        .and_then(|e| e.downcast_ref::<diesel::result::Error>())
    else {
        panic!("lost the URL decoder error");
    };
    assert_eq!(
        field.source().and_then(|e| e.downcast_ref::<ParseError>()),
        Some(&ParseError::RelativeUrlWithoutBase)
    );

    db.write(|conn| {
        conn.batch_execute(
            "UPDATE bookmarks SET address=CAST('https://example.org/' AS BLOB) WHERE id=1",
        )
    })
    .await?;
    assert_eq!(
        db.read(Bookmark(1)).await.unwrap_err().kind(),
        ErrorKind::Query
    );
    db.write(|conn| {
        diesel::update(bookmarks::table.find(1))
            .set(bookmarks::address.eq(None::<Address>))
            .execute(conn)
    })
    .await?;
    assert_eq!(db.read(Bookmark(1)).await?, None);
    Ok(())
}

#[test]
fn bookmark_urls_decode_text_in_the_installed_encoding() -> Result<(), Box<dyn Error>> {
    use futures_executor::block_on;

    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("bookmarks.sqlite");
        let oracle = rusqlite::Connection::open(&path)?;
        oracle.pragma_update(None, "encoding", encoding)?;
        oracle.execute_batch(
            "CREATE TABLE bookmarks(id INTEGER PRIMARY KEY, address TEXT);
             INSERT INTO bookmarks VALUES (1, 'https://example.org/café'), (2, NULL)",
        )?;
        let installed: String = oracle.pragma_query_value(None, "encoding", |row| row.get(0))?;
        assert_eq!(installed, encoding);

        let db = block_on(Database::open(&path))?;
        let address = block_on(db.read(Bookmark(1)))?.unwrap();
        assert_eq!(address.0.as_str(), "https://example.org/caf%C3%A9");
        assert_eq!(block_on(db.read(Bookmark(2)))?, None);

        if encoding == "UTF-8" {
            // A lossy replacement would still parse as a URL.
            oracle.execute(
                "UPDATE bookmarks SET address=CAST(? AS TEXT) WHERE id=1",
                [b"https://example.org/\xff".as_slice()],
            )?;
            let error = block_on(db.read(Bookmark(1))).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Query);
        }
        block_on(db.close())?;
    }
    Ok(())
}
