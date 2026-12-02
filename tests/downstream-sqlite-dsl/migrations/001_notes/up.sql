CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT NOT NULL);
CREATE VIRTUAL TABLE search USING fts5(title);
CREATE TRIGGER index_notes AFTER INSERT ON notes BEGIN
    INSERT INTO search(rowid, title) VALUES (new.id, new.title);
END;
