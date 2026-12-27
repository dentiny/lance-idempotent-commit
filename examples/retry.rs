use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use lance::{
    Dataset,
    dataset::{InsertBuilder, WriteMode, WriteParams},
};
use lance_idempotent_commit::{AppendToken, CommitOutcome};

fn row(id: i32) -> lance::Result<RecordBatch> {
    Ok(RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int32Array::from(vec![id])) as ArrayRef,
    )])?)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().join("data.lance");
    let uri = uri.to_str().unwrap();
    let base = Arc::new(InsertBuilder::new(uri).execute(vec![row(0)?]).await?);

    let token = AppendToken::new(&base, "import-42/part-7")?;
    let checkpoint = dir.path().join("checkpoint.json");
    // In production, durably persist one shared token per batch before submission.
    std::fs::write(&checkpoint, serde_json::to_vec(&token)?)?;
    let txn = InsertBuilder::new(base.clone())
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute_uncommitted(vec![row(1)?])
        .await?;
    // Simulate a successful write whose acknowledgement was lost.
    token.commit(base, txn.clone()).await?;

    let restored: AppendToken = serde_json::from_slice(&std::fs::read(checkpoint)?)?;
    let reopened = Arc::new(Dataset::open(uri).await?);
    assert_eq!(restored.committed_version(&reopened).await?, Some(2));
    // Even an unconditional resubmission is safe.
    let outcome = restored.commit(reopened, txn).await?;
    assert_eq!(outcome, CommitOutcome::AlreadyCommitted(2));
    let latest = Dataset::open(uri).await?;
    assert_eq!(latest.count_rows(None).await?, 2);
    println!("{outcome:?}, dataset version {}", latest.version_id());
    Ok(())
}
