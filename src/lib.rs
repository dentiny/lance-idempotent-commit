//! Retry an append to an existing Lance dataset using its original read version.
//!
//! Save the [`AppendToken`] before submitting the first commit. All writers for
//! one logical batch must reuse that token. Lance checks the key during commit,
//! including conflict resolution, so there is no separate check-then-write race.
//! Retain the base version and subsequent history for the entire retry window.
#![forbid(unsafe_code)]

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
use thiserror::Error;

/// Transaction property reserved for this protocol. Values are stored in Lance history.
pub const APPEND_KEY: &str = "lance-idempotent-commit.key";

#[derive(Debug, Error)]
pub enum Error {
    #[error("an append key cannot be blank")]
    EmptyKey,
    #[error("expected an existing, non-detached dataset version")]
    InvalidVersion,
    #[error("the append token belongs to another dataset or branch")]
    WrongTarget,
    #[error("transaction read version {actual} differs from token base {expected}")]
    WrongVersion { expected: u64, actual: u64 },
    #[error("only append transactions are supported")]
    NotAppend,
    #[error("an append must contain at least one staged fragment")]
    EmptyAppend,
    #[error("the transaction already carries a different append key")]
    ConflictingKey,
    #[error("transaction history is unavailable at version {0}")]
    MissingHistory(u64),
    #[error(transparent)]
    Lance(#[from] lance::Error),
}

/// Both outcomes identify the winning version, even if newer commits exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed(u64),
    AlreadyCommitted(u64),
}

impl CommitOutcome {
    pub fn version(self) -> u64 {
        match self {
            Self::Committed(v) | Self::AlreadyCommitted(v) => v,
        }
    }
}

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

    /// Reopen the exact staging snapshot after a restart, preserving the
    /// caller's object store and session. Never silently fall back to HEAD.
    pub async fn base_snapshot(&self, dataset: &Dataset) -> Result<Dataset, Error> {
        self.validate(dataset)?;
        let base = dataset.checkout_version(self.read_version).await?;
        self.validate(&base)?;
        Ok(base)
    }

    /// Find the winning append after a lost response, without staging data.
    ///
    /// Reads transactions from the original base (exclusive) to the observed
    /// branch head. Costs one lookup per intervening version until a match.
    /// Missing history is an error. A concurrent writer can still commit after
    /// this snapshot, so always use this same token for a retry after `None`.
    pub async fn committed_version(&self, dataset: &Dataset) -> Result<Option<u64>, Error> {
        self.validate(dataset)?;
        let head = dataset.latest_version_id().await?;
        if head < self.read_version {
            return Err(Error::InvalidVersion);
        }
        for version in self.read_version + 1..=head {
            let txn = dataset
                .read_transaction_by_version(version)
                .await?
                .ok_or(Error::MissingHistory(version))?;
            if matches!(txn.operation, Operation::Append { .. })
                && txn
                    .transaction_properties
                    .as_deref()
                    .and_then(|properties| properties.get(APPEND_KEY))
                    == Some(&self.key)
            {
                return Ok(Some(version));
            }
        }
        Ok(None)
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
