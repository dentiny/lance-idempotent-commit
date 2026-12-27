//! Lazy staging and publication share one replay decision.
use std::{convert::identity, future::Future, sync::Arc};

use lance::{
    Dataset,
    dataset::{CommitBuilder, transaction::Transaction},
};

use crate::{AppendToken, CommitOutcome, Error, PreparedAppend};

/// Append once per logical key. All attempts must start here or use
/// [`AppendToken::prepare`] with the same dataset and key.
///
/// Open input and stage an **uncommitted** transaction inside `stage`, using
/// the supplied snapshot. A known winner skips the callback entirely. Racing
/// attempts may both stage, but Lance publishes only one. The caller owns
/// retry scheduling and must keep the checkpoint and history across attempts.
pub async fn append<F>(
    dataset: Arc<Dataset>,
    key: impl Into<String>,
    stage: impl FnOnce(Arc<Dataset>) -> F,
) -> Result<CommitOutcome, Error>
where
    F: Future<Output = lance::Result<Transaction>>,
{
    AppendToken::prepare(dataset, key)
        .await?
        .execute_with(stage, identity)
        .await
}

impl PreparedAppend {
    /// Original snapshot for a split-phase writer. A recovered winner has no
    /// work to schedule. Use [`Self::execute_with`] to finish either case.
    pub fn snapshot(&self) -> Option<&Arc<Dataset>> {
        match self {
            Self::Ready { snapshot, .. } => Some(snapshot),
            Self::AlreadyCommitted(_) => None,
        }
    }

    /// Stage and publish with custom native commit settings. For parallel
    /// writers the callback can join workers and combine their transactions.
    /// Neither callback runs when preparation already found the winning version.
    pub async fn execute_with<F>(
        self,
        stage: impl FnOnce(Arc<Dataset>) -> F,
        configure: impl FnOnce(CommitBuilder<'static>) -> CommitBuilder<'static>,
    ) -> Result<CommitOutcome, Error>
    where
        F: Future<Output = lance::Result<Transaction>>,
    {
        match self {
            Self::AlreadyCommitted(version) => Ok(CommitOutcome::AlreadyCommitted(version)),
            Self::Ready { token, snapshot } => {
                let transaction = stage(snapshot.clone()).await?;
                token.commit_with(snapshot, transaction, configure).await
            }
        }
    }
}
