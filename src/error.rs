use thiserror::Error;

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
    #[error("invalid append checkpoint")]
    InvalidCheckpoint,
    #[error("append checkpoint storage failed: {0}")]
    Storage(#[from] object_store::Error),
    #[error(transparent)]
    Lance(#[from] lance::Error),
}
