//! Reads a packaged SQLite observation through the separately packaged RCA facade.

use std::error::Error;

use architecture::SharedReader;
use database::{
    Database, Observation, QueryState, ReadResult, Request,
    diesel::{self, prelude::*, sql_types::Integer},
};

#[derive(Eq, PartialEq, Hash)]
struct Number(i32);

impl Request for Number {
    type Output = i32;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<i32> {
        Ok(diesel::select(self.0.into_sql::<Integer>()).get_result(conn)?)
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    futures_executor::block_on(async {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(dir.path().join("numbers.sqlite"))
            .create_if_missing(true)
            .open()
            .await?;
        let reader: SharedReader<Observation<i32>> = db.observe(Number(17)).await?.into_shared();
        assert!(matches!(reader.read(Observation::snapshot)?, QueryState::Ready(n) if *n == 17));
        db.close().await?;
        assert!(matches!(reader.read(Observation::snapshot)?,
                         QueryState::Closed(None, Some(n)) if *n == 17));
        Ok(())
    })
}
