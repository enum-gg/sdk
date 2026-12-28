use std::{
    fs, io,
    path::{Path, PathBuf},
};

use tokio::task::{JoinHandle, spawn_blocking};

use crate::{Error, ErrorCode};

/// Remembers the last finished event in a small file.
#[derive(Debug, Clone)]
pub(crate) struct CursorFile(PathBuf);

impl CursorFile {
    pub fn new(path: &Path) -> Self {
        Self(path.to_owned())
    }

    pub async fn load(&self) -> Result<Option<String>, Error> {
        let path = self.0.clone();
        let read = spawn_blocking(move || fs::read_to_string(path)).await;
        match read.unwrap_or_else(|err| Err(io::Error::other(err))) {
            Ok(text) => Ok(Some(text.trim().to_owned()).filter(|text| !text.is_empty())),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(self.failed("read", err)),
        }
    }

    /// Goes on even if nobody waits for it, so a cancelled `next()` cannot leave
    /// two writes at once.
    pub fn save(&self, cursor: String) -> JoinHandle<io::Result<()>> {
        let path = self.0.clone();
        spawn_blocking(move || {
            let mut beside = path.clone().into_os_string();
            beside.push(".tmp");
            // Written beside it and moved, so a crash cannot leave half a cursor.
            fs::write(&beside, cursor)?;
            fs::rename(&beside, path)
        })
    }

    pub fn failed(&self, what: &str, err: io::Error) -> Error {
        let message = format!(
            "Could not {what} the cursor file {}: {err}",
            self.0.display()
        );
        Error::new(ErrorCode::CursorFile, message).because(err)
    }
}
