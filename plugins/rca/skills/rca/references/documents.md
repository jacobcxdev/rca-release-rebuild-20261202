# Save and close a document

Use `rca-persistence` for a value that you encode and restore as a document. Your application supplies the codec.
For files, enable its `file` feature. For rows, joins, or transactions, use SQLite instead.

Use `Document` for one owner. For a shared editing session, use `SharedDocument`.
If independent writers must reject stale saves, use `SharedDocument::revisioned` with a backend that checks the revision and writes in one operation.
The ordinary constructors write unconditionally. The supplied file backend cannot check revisions.

## Exit without losing an edit

1. Load the document. If loading fails, report the error. Do not overwrite malformed data with a default.
2. Submit the edit. For a `Document`, send the action from `Action::close()`; for a `SharedDocument`, use `SharedDocumentAction::close()`. Keep the accompanying persistence receipt.
3. Wait for that receipt to succeed. Completing a Store action does not prove that storage saved the edit.
4. Await `FileBackend::close()` or `SharedDocumentOwner::close()`, as appropriate. Keep the runtime running through cleanup.
5. Shut down the Store. To prove ordinary restart, open a fresh document on the same storage and check the restored value.

For a save without closing, use a flush receipt. If a close fails to save, it keeps edits closed. Correct the cause and submit a new close for a new receipt.
An error during or after file replacement does not tell you which bytes are on disk. If cancellation loses the acknowledgement, abort the document and wait for backend cleanup before reopening.

The matched repository guide is `docs/usage/persistence.md`. The CLI in `examples/persistent-counter/README.md` demonstrates save, close, and restart.
