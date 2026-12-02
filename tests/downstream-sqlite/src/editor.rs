//! Creates and edits reminders without exposing database-generated fields for writing.

use database::{
    Database,
    diesel::{self, prelude::*, sql_types::Text},
};
use serde::{Deserialize, Serialize};

diesel::table! {
    reminders (id) {
        id -> Integer,
        title -> Text,
        #[sql_name = "group"]
        category -> Text,
        note -> Nullable<Text>,
        assigned_to -> Nullable<Text>,
        search_title -> Text,
        title_length -> Integer,
    }
}

/// Ordinary editable fields have the same representation in rows and drafts.
#[derive(
    Debug, PartialEq, Eq, Queryable, Selectable, Insertable, AsChangeset, Serialize, Deserialize,
)]
#[diesel(table_name = reminders)]
struct Content {
    // This existing JSON field must not follow the SQL name.
    #[serde(rename = "displayTitle")]
    title: String,
    #[serde(rename = "group")]
    category: String,
}

#[derive(Debug, PartialEq, Eq, HasQuery)]
#[cfg_attr(feature = "derived-model", derive(database::Draft))]
#[cfg_attr(feature = "derived-model", draft(name = Draft, changeset))]
#[diesel(table_name = reminders)]
struct Reminder {
    #[cfg_attr(feature = "derived-model", draft(default))]
    id: i32,
    #[diesel(embed)]
    content: Content,
    #[cfg_attr(feature = "derived-model", draft(default))]
    note: Option<String>,
    #[diesel(column_name = assigned_to)]
    assignee: Option<String>,
    #[cfg_attr(feature = "derived-model", draft(skip))]
    search_title: String,
    #[cfg_attr(feature = "derived-model", draft(skip))]
    title_length: i32,
}

#[cfg(not(feature = "derived-model"))]
#[derive(Insertable, AsChangeset)]
#[diesel(table_name = reminders)]
struct Draft {
    id: Option<i32>,
    #[diesel(embed)]
    content: Content,
    // None omits the column; Some(None) binds SQL NULL.
    note: Option<Option<String>>,
    #[diesel(column_name = assigned_to, treat_none_as_default_value = false, treat_none_as_null = true)]
    assignee: Option<String>,
}

#[cfg(not(feature = "derived-model"))]
impl From<Reminder> for Draft {
    fn from(row: Reminder) -> Self {
        Self {
            id: Some(row.id),
            content: row.content,
            note: Some(row.note),
            assignee: row.assignee,
        }
    }
}

/// A saved form can carry local state that has no SQL column.
#[derive(Serialize, Deserialize)]
struct SavedForm {
    #[serde(flatten)]
    content: Content,
    scratch: String,
    #[serde(skip)]
    validation_message: String,
}

struct Editor {
    draft: Draft,
    validation_message: String,
}

impl Editor {
    async fn save(self, db: &Database) -> Result<Reminder, Box<dyn std::error::Error>> {
        if !self.validation_message.is_empty() {
            return Err(self.validation_message.into());
        }
        let draft = self.draft;
        Ok(db
            .write(move |conn| {
                diesel::insert_into(reminders::table)
                    .values(&draft)
                    .on_conflict(reminders::id)
                    .do_update()
                    .set(&draft)
                    .returning(Reminder::as_returning())
                    .get_result(conn)
            })
            .await?)
    }
}

pub(super) async fn exercise(db: &Database) -> Result<(), Box<dyn std::error::Error>> {
    let mut form: SavedForm = serde_json::from_str(
        r#"{"group":"Shopping","displayTitle":"Lemons","scratch":"private reminder"}"#,
    )?;
    form.validation_message = "do not persist".into();
    let json = serde_json::to_string(&form)?;
    form.validation_message.clear();
    let create = Editor {
        draft: Draft {
            id: None,
            content: form.content,
            note: None,
            assignee: None,
        },
        validation_message: form.validation_message,
    };
    let original = create.save(db).await?;
    #[derive(QueryableByName)]
    struct WireNames {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        matched: bool,
    }
    let matched = db
        .read_with(move |conn| {
            Ok(diesel::sql_query(
                r#"SELECT "group" = json_extract(?1, '$.group')
                  AND title = json_extract(?1, '$.displayTitle')
                  AND json_type(?1, '$.title') IS NULL
                  AND json_extract(?1, '$.scratch') = 'private reminder'
                  AND json_type(?1, '$.validation_message') IS NULL
                  AND NOT EXISTS(SELECT 1 FROM pragma_table_xinfo('reminders')
                                 WHERE name IN ('scratch', 'validation_message')) AS matched
               FROM reminders WHERE id = 1"#,
            )
            .bind::<Text, _>(json)
            .get_result::<WireNames>(conn)?
            .matched)
        })
        .await?;
    assert!(matched);
    assert_eq!(original.id, 1);
    assert_eq!(original.note.as_deref(), Some("Inbox"));
    assert_eq!(original.assignee, None);
    assert_eq!(
        (original.search_title.as_str(), original.title_length),
        ("lemons", 6)
    );

    let mut edit = Editor {
        draft: original.into(),
        validation_message: String::new(),
    };
    edit.draft.content.title = "Pears".into();
    edit.draft.note = Some(None);
    edit.draft.assignee = Some("Mina".into());
    let edited = edit.save(db).await?;
    assert_eq!((edited.id, edited.note.as_deref()), (1, None));
    assert_eq!(
        (edited.search_title.as_str(), edited.title_length),
        ("pears", 5)
    );

    let mut duplicate = Draft::from(edited);
    duplicate.id = Some(41);
    duplicate.content.category = "Gifts".into();
    duplicate.note = Some(Some("".into()));
    let copied = Editor {
        draft: duplicate,
        validation_message: String::new(),
    }
    .save(db)
    .await?;
    let mut edit = Draft::from(copied);
    edit.note = None;
    edit.assignee = None;
    let saved = Editor {
        draft: edit,
        validation_message: String::new(),
    }
    .save(db)
    .await?;
    assert_eq!(
        (saved.note.as_deref(), saved.assignee.as_deref()),
        (Some(""), None)
    );

    let mut invalid = Draft::from(saved);
    invalid.content.title.clear();
    assert!(
        Editor {
            draft: invalid,
            validation_message: "A title is required".into()
        }
        .save(db)
        .await
        .is_err()
    );

    let rows = db
        .read_with(|conn| {
            Ok(Reminder::query()
                .order(reminders::id)
                .load::<Reminder>(conn)?)
        })
        .await?;
    let summaries: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.id,
                row.content.title.as_str(),
                row.content.category.as_str(),
                row.note.as_deref(),
                row.assignee.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        summaries,
        [
            (1, "Pears", "Shopping", None, Some("Mina")),
            (41, "Pears", "Gifts", Some(""), None)
        ]
    );
    Ok(())
}
