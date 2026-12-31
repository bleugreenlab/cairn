use std::path::PathBuf;

use super::private_file::PrivateFile;
use super::{KeyCustody, KeyRead};
use crate::seal::Dek;

pub struct KeyFileCustody {
    file: PrivateFile,
}

impl KeyFileCustody {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            file: PrivateFile::new(path.into()),
        }
    }

    fn lock_scope(&self) -> String {
        self.file.path().file_name().map_or_else(
            || "secret-store-key".into(),
            |name| name.to_string_lossy().into_owned(),
        )
    }
}

impl KeyCustody for KeyFileCustody {
    fn describe(&self) -> String {
        format!("the key file {}", self.file.path().display())
    }

    fn load(&self) -> KeyRead {
        match self.file.read() {
            Ok(None) => KeyRead::Absent,
            Ok(Some(text)) => match Dek::from_text(&text) {
                Some(dek) => KeyRead::Present(dek),
                None => KeyRead::Unavailable("it does not hold a data key".into()),
            },
            Err(reason) => KeyRead::Unavailable(reason),
        }
    }

    fn load_without_prompting(&self) -> Option<KeyRead> {
        Some(self.load())
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        self.file.create(&dek.to_text())
    }

    fn destroy(&self) -> Result<(), String> {
        self.file.remove()
    }

    fn mint_lock(&self) -> Result<(PathBuf, String), String> {
        Ok((self.file.ensure_dir()?.to_path_buf(), self.lock_scope()))
    }

    fn leftovers(&self) -> Vec<PathBuf> {
        self.file.leftovers()
    }
}
