use std::sync::Arc;

use lance::{
    Dataset,
    dataset::{
        CommitBuilder,
        transaction::{Operation, Transaction},
    },
};
use lance_table::format::{Fragment, is_detached_version};
use serde::{Deserialize, Serialize};

use crate::{CommitOutcome, Error};

/// Transaction property reserved for this protocol. Values are stored in Lance history.
pub const APPEND_KEY: &str = "lance-idempotent-commit.key";

/// Durable identity of a logical append. Serialize it in the job checkpoint.
///
/// A fresh token based on a newer snapshot starts a new deduplication window.
/// Never reuse a key for a different batch. The first append wins even when
/// subsequent attempts stage different fragments. The token includes the dataset
/// URI, so keep credentials out of URIs and protect the checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendToken {
    uri: String,
    branch: Option<String>,
    read_version: u64,
    key: String,
}

impl AppendToken {
    /// Capture the snapshot used to stage the append.
    pub fn new(dataset: &Dataset, key: impl Into<String>) -> Result<Self, Error> {
        let token = Self {
            uri: dataset.uri().to_owned(),
            branch: dataset.manifest().branch.clone(),
            read_version: dataset.version_id(),
            key: key.into(),
        };
        token.validate(dataset)?;
        Ok(token)
    }

    pub fn read_version(&self) -> u64 {
        self.read_version
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    fn validate(&self, dataset: &Dataset) -> Result<(), Error> {
        if self.key.trim().is_empty() {
            return Err(Error::EmptyKey);
        }
        if self.read_version == 0
            || is_detached_version(self.read_version)
            || is_detached_version(dataset.version_id())
        {
            return Err(Error::InvalidVersion);
        }
        if self.uri != dataset.uri() || self.branch != dataset.manifest().branch {
            return Err(Error::WrongTarget);
        }
        Ok(())
    }

    /// Commit fragments staged for this dataset at [`Self::read_version`].
    /// Raw fragment metadata carries no dataset identity. Callers must verify provenance.
    pub async fn commit_fragments(
        &self,
        dataset: Arc<Dataset>,
        fragments: Vec<Fragment>,
    ) -> Result<CommitOutcome, Error> {
        let txn = Transaction::new_from_version(self.read_version, Operation::Append { fragments });
        self.commit(dataset, txn).await
    }

    /// Submit a staged Lance append without changing its UUID or unrelated properties.
    ///
    /// The destination can be reopened at a newer version. The transaction must
    /// still be based on the original snapshot. Only Lance's typed duplicate
    /// result is converted to success. Other failures may have an unknown commit
    /// status, so preserve the token and staged files when retrying.
    pub async fn commit(
        &self,
        dataset: Arc<Dataset>,
        mut transaction: Transaction,
    ) -> Result<CommitOutcome, Error> {
        self.validate(&dataset)?;
        let Operation::Append { fragments } = &transaction.operation else {
            return Err(Error::NotAppend);
        };
        if fragments.is_empty() {
            return Err(Error::EmptyAppend);
        }
        if transaction.read_version != self.read_version {
            return Err(Error::WrongVersion {
                expected: self.read_version,
                actual: transaction.read_version,
            });
        }
        let properties = Arc::make_mut(
            transaction
                .transaction_properties
                .get_or_insert_with(Default::default),
        );
        if properties
            .get(APPEND_KEY)
            .is_some_and(|key| key != &self.key)
        {
            return Err(Error::ConflictingKey);
        }
        properties.insert(APPEND_KEY.to_owned(), self.key.clone());

        match CommitBuilder::new(dataset)
            .with_append_idempotency_property(APPEND_KEY)
            .execute(transaction)
            .await
        {
            Ok(winner) => Ok(CommitOutcome::Committed(winner.version_id())),
            Err(error) => match error.append_already_committed_version() {
                Some(version) => Ok(CommitOutcome::AlreadyCommitted(version)),
                None => Err(error.into()),
            },
        }
    }
}
