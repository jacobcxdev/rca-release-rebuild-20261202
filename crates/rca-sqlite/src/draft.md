Creates an insertable companion from a named read model.

Enable the `derive` feature on `rca-sqlite`. Name the companion
explicitly, and give the model a Diesel table name. Add `changeset` only if the
companion also represents updates. Use a migration to create the physical table.

```rust
use rca_sqlite::Draft;
use rca_sqlite::diesel::{self, prelude::*};

diesel::table! { notes (id) { id -> Integer, text -> Text, folder -> Nullable<Text>, length -> Integer, } }

#[derive(HasQuery, Draft)]
#[diesel(table_name = notes)]
#[draft(name = NoteDraft, changeset)]
struct Note {
    #[draft(default)]
    id: i32,
    text: String,
    #[draft(default)]
    folder: Option<String>,
    #[draft(skip)]
    length: i32,
}

let new = NoteDraft { id: None, text: "Milk".into(), folder: None };
let row = Note { id: 7, text: "Milk".into(), folder: None, length: 4 };
let mut existing = NoteDraft::from(row);
assert_eq!(existing.id, Some(7));
assert_eq!(existing.folder, Some(None));
existing.text = "Bread".into();
```

A `default` field adds one outer `Option`: `None` omits the assignment,
whereas `Some(None)` binds NULL to a nullable column. On update, omission
leaves the stored value alone; it does not reset it to the database default.
Converting a loaded model preserves every field included in the draft, including a stored NULL.
`skip` leaves the field out of the draft entirely. Manual SQL and Diesel
assignments remain available and must respect the installed schema.

A field marked `#[draft(skip)]` cannot be assigned through the draft:

```compile_fail,E0609
# use rca_sqlite::diesel;
# diesel::table! { notes (id) { id -> Integer, length -> Integer, } }
#[derive(rca_sqlite::Draft)]
#[diesel(table_name = notes)]
#[draft(name = NoteDraft)]
struct Note { id: i32, #[draft(skip)] length: i32 }
let mut draft = NoteDraft { id: 7 };
draft.length = 19;
```

Ordinary fields remain required:

```compile_fail,E0063
# use rca_sqlite::diesel;
# diesel::table! { notes (id) { id -> Integer, text -> Text, } }
#[derive(rca_sqlite::Draft)]
#[diesel(table_name = notes)]
#[draft(name = NoteDraft)]
struct Note { #[draft(default)] id: i32, text: String }
let _ = NoteDraft { id: None };
```

The draft and its fields keep the visibility of the read model and its fields:

```compile_fail,E0616
mod catalogue {
    use rca_sqlite::diesel;
    diesel::table! { notes (id) { id -> Integer, text -> Text, } }
    #[derive(rca_sqlite::Draft)]
    #[diesel(table_name = notes)]
    #[draft(name = NoteDraft)]
    pub struct Note { pub id: i32, text: String }
}
fn rename(draft: &mut catalogue::NoteDraft) { draft.text.clear(); }
```
