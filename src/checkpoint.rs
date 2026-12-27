//! Dataset-local token persistence. Only Lance publishes the winning append.
use std::sync::Arc;

use lance::Dataset;
use object_store::{ObjectStoreExt, PutMode, path::Path};

use crate::{AppendToken, Error};

/// Result of preparing a logical append, before any input needs to be read.
#[derive(Debug)]
pub enum PreparedAppend {
    /// Stage on this snapshot and submit through this token, even after a race.
    Ready {
        token: AppendToken,
        snapshot: Arc<Dataset>,
    },
    /// A previous attempt succeeded. No staging or publication is needed.
    AlreadyCommitted(u64),
}

fn checkpoint(dataset: &Dataset, key: &str) -> Result<Path, Error> {
    let root = dataset.versions_dir().parent().ok_or(Error::WrongTarget)?;
    // Never interpret caller-controlled keys or branch names as path components.
    let branch = dataset.manifest().branch.as_deref().unwrap_or_default();
    Ok(root
        .join("_append_keys")
        .join("v1")
        .join(blake3::hash(branch.as_bytes()).to_hex().as_str())
        .join(blake3::hash(key.as_bytes()).to_hex().as_str()))
}

impl AppendToken {
    /// Atomically create or resume a dataset-local checkpoint before staging.
    ///
    /// Use a unique key per logical append. All attempts must use this method
    /// from the first submission. Keep the checkpoint and version history for
    /// the retry window. The store must support conditional creation. Serialized
    /// tokens contain the URI and key, so neither should include secrets.
    pub async fn prepare(
        dataset: Arc<Dataset>,
        key: impl Into<String>,
    ) -> Result<PreparedAppend, Error> {
        let token = Self::new(&dataset, key)?;
        let path = checkpoint(&dataset, token.key())?;
        let store = dataset.object_store(None).await?;
        let record = serde_json::to_vec(&token).map_err(|_| Error::InvalidCheckpoint)?;
        match store
            .inner
            .put_opts(&path, record.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => {
                return Ok(PreparedAppend::Ready {
                    token,
                    snapshot: dataset,
                });
            }
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {}
            Err(error) => return Err(error.into()),
        }

        let bytes = store.inner.get(&path).await?.bytes().await?;
        let saved: Self = serde_json::from_slice(&bytes).map_err(|_| Error::InvalidCheckpoint)?;
        if saved.key() != token.key() {
            return Err(Error::InvalidCheckpoint);
        }
        if let Some(version) = saved.committed_version(&dataset).await? {
            return Ok(PreparedAppend::AlreadyCommitted(version));
        }
        let snapshot = if dataset.version_id() == saved.read_version() {
            dataset
        } else {
            Arc::new(saved.base_snapshot(&dataset).await?)
        };
        Ok(PreparedAppend::Ready {
            token: saved,
            snapshot,
        })
    }
}
