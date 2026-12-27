# lance-idempotent-commit

Retry a staged append to an existing Lance dataset after a timeout, worker
restart or duplicate delivery. The winning commit version stays the same even
if another writer has advanced the dataset. Requires Lance 15 and Arrow 59.

Run the [local example](examples/retry.rs) with `cargo run --locked --example retry`.
It saves the token, commits a batch, discards the acknowledgement, reopens the
dataset and submits the same transaction again. Expect `AlreadyCommitted(2)`
and two total rows, including the initial row.

## Write protocol

1. Allocate a unique key for the logical batch, such as a job ID and partition
   number. Create `AppendToken::new(&dataset, key)` **once** and persist it
   durably before any worker can commit. Use a shared checkpoint with
   create-if-absent semantics when workers race to initialize a batch.
2. Stage against that snapshot with Lance's `InsertBuilder` in append mode.
   Pass the uncommitted transaction to `token.commit(dataset, txn)`. For a
   collection of fragments already staged for that snapshot, use
   `token.commit_fragments(dataset, fragments)`. The caller must ensure the
   files belong to the intended target and schema.
3. Treat both `Committed(version)` and `AlreadyCommitted(version)` as success.
   Record `outcome.version()` in the job checkpoint.
4. After a lost response, reload the same token. Submit the transaction again
   or call `token.committed_version(&dataset)` to recover the winning version
   without staging. If you need to restage, `token.base_snapshot(&dataset)`
   opens the original read version.

## Guarantees and limits

Lance resolves conflicts using the transaction property
`lance-idempotent-commit.key` after the token's read version. All writers for a
logical batch must participate. Recreating the token at a newer version can
admit a duplicate. The first append wins even if another attempt supplied
different data. Use a new key for every distinct batch.

The recovery lookup scans transaction history through the observed branch head.
A negative result can race with a writer. Always commit through the token.
Retain the base, transaction history and staged files throughout the retry
window. Treat missing history and unknown commit status as errors. Never delete
files solely because a retry returned `AlreadyCommitted`. A winner may reference
those same files. Independent staging can leave orphan files for later cleanup.

Use the same URI and branch throughout the job. Keep credentials out of the URI,
which is part of the serialized token. Do not drop and recreate the dataset or
branch during the retry window. This protocol covers individual attached
appends only. It does not deduplicate rows, overwrite operations or external
side effects.
