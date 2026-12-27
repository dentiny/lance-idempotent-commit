# lance-idempotent-commit

Retry a staged append to an existing Lance dataset after a timeout, worker
restart or duplicate delivery. The winning commit version stays the same even
if another writer has advanced the dataset. Requires Lance 15 and Arrow 59.

## Lazy appends

Call `append(dataset, key, stage)` for each attempt. The crate creates or
recovers the checkpoint, looks for a previous winner, supplies the original
snapshot to the staging callback and publishes the transaction through Lance.
Open the input inside the callback and return an uncommitted append transaction.
A known winner skips the entire callback, including input reads. Two attempts
that start concurrently may both stage files. Only one can publish.

For parallel writes use `AppendToken::prepare` at open time. Schedule workers
only for `prepared.snapshot()` and finish with `prepared.execute_with` to
combine their transactions and configure the native commit builder. A known
winner skips both callbacks. Callers remain responsible for scheduling retries.

## Dataset-managed checkpoints

Call `AppendToken::prepare(dataset, key)` before reading input on every attempt.
Use a stable key for one logical append and a new key for changed input.
The first attempt uses an atomic create in the dataset’s object store. Only the
branch and key are hashed for the path. No input rows are hashed.

- `PreparedAppend::Ready { token, snapshot }` supplies the original snapshot for
  staging. Submit the staged transaction with `token.commit` or use
  `token.commit_with` to configure Lance’s commit handler, session or retry options.
  The token applies the idempotency property after customization.
- `PreparedAppend::AlreadyCommitted(version)` means the previous attempt won.
  Return success without reading input or staging fragments again.

The store must support conditional creation. Keep `_append_keys/v1/` and Lance
history for as long as a job can retry. The checkpoint contains the dataset URI
and key in plain text. Keep credentials and secrets out of both. A checkpoint
records the starting snapshot only. Lance transaction history establishes success.

## Caller-managed checkpoints

Use this alternative when a job store already persists tokens. Choose one
checkpoint strategy for the entire lifetime of a logical append.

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
