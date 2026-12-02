//! Keeps an owned temporary directory alive until both SQLite workers release their files.

use std::path::{Path, PathBuf};

use crate::{Error, ErrorKind, Operation};

#[cfg(test)]
mod tests;

/// Distinguishes an application file that must survive close from an isolated fixture.
pub(crate) enum Location {
    /// Leaves the application's file in place.
    Path(PathBuf),
    /// Creates a unique private directory on the writer thread.
    Temporary,
}

impl From<PathBuf> for Location {
    fn from(path: PathBuf) -> Self {
        Self::Path(path)
    }
}

impl Location {
    /// Attempts cleanup after the workers return and reports any failure alongside their result.
    pub(crate) fn with_file(
        self,
        serve: impl FnOnce(&Path) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match self {
            Self::Path(path) => serve(&path),
            Self::Temporary => {
                let mut builder = tempfile::Builder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    builder.permissions(std::fs::Permissions::from_mode(0o700))
                };
                let directory = builder.prefix("rca-sqlite-").tempdir().map_err(|cause| {
                    Error::caused(Operation::Open, ErrorKind::Open, Box::new(cause))
                })?;
                let result = serve(&directory.path().join("fixture.sqlite"));
                match (result, directory.close()) {
                    (result, Ok(())) => result,
                    (Ok(()), Err(cause)) => Err(Error::caused(
                        Operation::Close,
                        ErrorKind::Cleanup,
                        Box::new(cause),
                    )),
                    (Err(primary), Err(cause)) => Err(primary.with_cleanup(cause)),
                }
            }
        }
    }
}
