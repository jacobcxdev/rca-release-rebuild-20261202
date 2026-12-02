CREATE TABLE reminders (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    "group" TEXT NOT NULL,
    note TEXT DEFAULT 'Inbox',
    assigned_to TEXT DEFAULT 'Service',
    search_title TEXT NOT NULL GENERATED ALWAYS AS (lower(title)) STORED,
    title_length INTEGER NOT NULL GENERATED ALWAYS AS (length(title)) VIRTUAL
);
