//! A dedicated reader policy cannot replace opaque installation on the same connection.

use rca_sqlite::{Database, ErrorKind, Operation};

#[test]
fn incompatible_reader_installers_fail_before_creating_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("must-not-open.sqlite");
    for custom_configure in [true, false] {
        let builder = Database::builder(&path).create_if_missing(true);
        let builder = if custom_configure {
            builder.configure_connections(|_| -> Result<(), std::io::Error> {
                panic!("ordinary setup ran before validation")
            })
        } else {
            builder.reader_temp_schema("CREATE TEMP TABLE notes(value)")
        };
        let failure = futures_executor::block_on(
            builder
                .install_reader_policy(|_| panic!("dedicated installer ran before validation"))
                .open(),
        )
        .unwrap_err();
        assert_eq!(failure.operation(), Operation::Configure);
        assert_eq!(failure.kind(), ErrorKind::Configuration);
        assert!(!path.exists());
    }
}
