use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use beehive_core::{BlobRef, BlobStore, StoreError, StoreResult};

use crate::backend;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct FileBlobStore {
    root: PathBuf,
}

impl FileBlobStore {
    pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        fs::create_dir_all(root.as_ref())?;
        Ok(Self {
            root: root.as_ref().canonicalize()?,
        })
    }

    fn write_blob(&self, digest: &str, data: &[u8]) -> io::Result<()> {
        let path = self.blob_path(digest)?;
        let mut temporary = tempfile::NamedTempFile::new_in(&self.root)?;
        temporary.write_all(data)?;
        temporary.as_file().sync_all()?;
        match temporary.persist_noclobber(&path) {
            Ok(_) => {}
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
                self.read_blob(digest)?.ok_or(error.error)?;
            }
            Err(error) => return Err(error.error),
        }
        #[cfg(unix)]
        fs::File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    fn read_blob(&self, digest: &str) -> io::Result<Option<Vec<u8>>> {
        let path = self.blob_path(digest)?;
        let data = match fs::read(path) {
            Ok(data) => data,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if digest != content_digest(&data) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "stored blob does not match its SHA-256 digest",
            ));
        }
        Ok(Some(data))
    }

    fn blob_path(&self, digest: &str) -> io::Result<PathBuf> {
        let valid = digest.len() == 64
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if !valid {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid blob digest",
            ));
        }
        Ok(self.root.join(digest))
    }
}

fn content_digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

#[async_trait]
impl BlobStore for FileBlobStore {
    async fn put(&self, media_type: &str, bytes: Vec<u8>) -> StoreResult<BlobRef> {
        let store = self.clone();
        let media_type = media_type.to_owned();
        tokio::task::spawn_blocking(move || {
            let key = content_digest(&bytes);
            store.write_blob(&key, &bytes).map_err(backend)?;
            Ok(BlobRef {
                key,
                media_type,
                size: bytes.len() as u64,
            })
        })
        .await
        .map_err(backend)?
    }

    async fn get(&self, blob: &BlobRef) -> StoreResult<Option<Vec<u8>>> {
        let store = self.clone();
        let blob = blob.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = store.read_blob(&blob.key).map_err(|error| {
                if error.kind() == io::ErrorKind::InvalidInput {
                    StoreError::Invalid(error.to_string())
                } else {
                    backend(error)
                }
            })?;
            if bytes
                .as_ref()
                .is_some_and(|bytes| bytes.len() as u64 != blob.size)
            {
                return Err(StoreError::Invalid(
                    "blob size does not match its reference".into(),
                ));
            }
            Ok(bytes)
        })
        .await
        .map_err(backend)?
    }
}
