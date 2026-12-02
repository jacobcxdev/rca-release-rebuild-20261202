//! External Diesel integration test. The observer needs the third-party backend
//! opt-in to inspect collected binds; the new operations themselves do not.

use diesel::query_builder::{AstPass, QueryBuilder, QueryFragment};
use diesel::sql_types::Text;
use diesel::sqlite::{
    Sqlite, SqliteBindCollector, SqliteBindValueRef, SqliteQueryBuilder, SqliteType,
};
use diesel::{QueryResult, debug_query};

struct Fragment<'a> {
    identifier: Option<&'a str>,
    texts: &'a [&'a str],
    cacheable: bool,
    specialised: bool,
}

impl QueryFragment<Sqlite> for Fragment<'_> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        if !self.cacheable {
            pass.unsafe_to_cache_prepared();
        }
        if let Some(name) = self.identifier {
            if self.specialised {
                pass.push_sqlite_identifier(name);
            } else {
                pass.push_identifier(name)?;
            }
        }
        for &text in self.texts {
            if self.specialised {
                pass.push_sqlite_text(text);
            } else {
                pass.push_bind_param::<Text, _>(text)?;
            }
        }
        Ok(())
    }
}

#[test]
fn sqlite_operations_preserve_all_six_passes() -> QueryResult<()> {
    let value = String::from("O'Brien\0雪");
    let texts = [value.as_str(), ""];
    let cases: [(Option<&str>, &[&str], &str); 5] = [
        (None, &[], ""),
        (Some(""), &[], "``"),
        (None, &[""], "?"),
        (Some("a`b"), &texts, "`a``b`??"),
        (Some("a\0b"), &[], "`a\0b`"),
    ];
    for (identifier, texts, sql) in cases {
        for cacheable in [true, false] {
            for specialised in [false, true] {
                let fragment = Fragment {
                    identifier,
                    texts,
                    cacheable,
                    specialised,
                };
                let mut builder = SqliteQueryBuilder::new();
                fragment.to_sql(&mut builder, &Sqlite)?;
                assert_eq!(builder.finish(), sql);
                assert_eq!(
                    debug_query::<Sqlite, _>(&fragment).to_string(),
                    format!("{sql} -- binds: {texts:?}")
                );
                assert_eq!(fragment.count_binds(&Sqlite)?, texts.len());
                assert_eq!(
                    fragment.is_noop(&Sqlite)?,
                    identifier.is_none() && texts.is_empty()
                );
                assert_eq!(fragment.is_safe_to_cache_prepared(&Sqlite)?, cacheable);

                let mut collector = SqliteBindCollector::new();
                fragment.collect_binds(&mut collector, &mut (), &Sqlite)?;
                assert_eq!(collector.binds().len(), texts.len());
                for ((value, storage), &expected) in collector.binds().zip(texts) {
                    assert_eq!(storage, SqliteType::Text);
                    let SqliteBindValueRef::BorrowedString(actual) = value else {
                        panic!("SQLite text did not borrow the original string: {value:?}");
                    };
                    assert!(core::ptr::eq(*actual, expected));
                }
            }
        }
    }
    Ok(())
}
