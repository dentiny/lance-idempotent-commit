use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use lance::{
    Dataset,
    dataset::{
        InsertBuilder, WriteMode, WriteParams,
        transaction::{Operation, Transaction},
    },
};
use lance_idempotent_commit::{APPEND_KEY, AppendToken, CommitOutcome::*, Error, PreparedAppend};
use std::{collections::HashMap, sync::Arc};

fn batch(value: i32) -> RecordBatch {
    RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(vec![value])) as ArrayRef)])
        .unwrap()
}

async fn create() -> (tempfile::TempDir, Arc<Dataset>) {
    let dir = tempfile::tempdir().unwrap();
    let dataset = InsertBuilder::new(dir.path().to_str().unwrap())
        .execute(vec![batch(0)])
        .await
        .unwrap();
    (dir, Arc::new(dataset))
}

async fn stage(dataset: &Arc<Dataset>, value: i32) -> Transaction {
    InsertBuilder::new(dataset.clone())
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute_uncommitted(vec![batch(value)])
        .await
        .unwrap()
}

#[tokio::test]
async fn retry_from_checkpoint_returns_original_version_after_another_writer() {
    let (_dir, base) = create().await;
    let token = AppendToken::new(&base, "part-1").unwrap();
    let checkpoint = serde_json::to_vec(&token).unwrap();
    let mut txn = stage(&base, 1).await;
    txn.transaction_properties = Some(Arc::new(HashMap::from([("source".into(), "a".into())])));
    let first = token.commit(base.clone(), txn.clone()).await.unwrap();
    assert_eq!(first, Committed(2));
    let next = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let properties = next
        .read_transaction()
        .await
        .unwrap()
        .unwrap()
        .transaction_properties
        .unwrap();
    assert_eq!(properties[APPEND_KEY], "part-1");
    assert_eq!(properties["source"], "a");
    let other = AppendToken::new(&next, "part-2").unwrap();
    assert_eq!(
        other
            .commit(next.clone(), stage(&next, 2).await)
            .await
            .unwrap(),
        Committed(3)
    );

    let restored: AppendToken = serde_json::from_slice(&checkpoint).unwrap();
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    assert_eq!(
        restored.commit(latest.clone(), txn).await.unwrap(),
        AlreadyCommitted(2)
    );
    let latest = Dataset::open(base.uri()).await.unwrap();
    assert_eq!(latest.version_id(), 3);
    assert_eq!(latest.count_rows(None).await.unwrap(), 3);
}

#[tokio::test]
async fn independent_fragment_attempts_share_one_winner() {
    let (_dir, base) = create().await;
    let token = AppendToken::new(&base, "part-1").unwrap();
    let Operation::Append { fragments } = stage(&base, 1).await.operation else {
        unreachable!()
    };
    let second = stage(&base, 2).await;
    let (a, b) = tokio::join!(
        token.commit_fragments(base.clone(), fragments),
        token.commit(base.clone(), second)
    );
    assert!(matches!(
        (a.unwrap(), b.unwrap()),
        (Committed(2), AlreadyCommitted(2)) | (AlreadyCommitted(2), Committed(2))
    ));
    let latest = Dataset::open(base.uri()).await.unwrap();
    assert_eq!(latest.version_id(), 2);
    assert_eq!(latest.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn invalid_inputs_publish_nothing() {
    let (_dir, base) = create().await;
    let (_other_dir, other) = create().await;
    assert!(matches!(
        AppendToken::new(&base, "  "),
        Err(Error::EmptyKey)
    ));
    let token = AppendToken::new(&base, "k").unwrap();
    let mut txn = stage(&base, 1).await;
    assert!(matches!(
        token.commit(other.clone(), txn.clone()).await,
        Err(Error::WrongTarget)
    ));
    assert!(matches!(
        token.commit_fragments(base.clone(), vec![]).await,
        Err(Error::EmptyAppend)
    ));
    txn.read_version += 1;
    assert!(matches!(
        token.commit(base.clone(), txn.clone()).await,
        Err(Error::WrongVersion { .. })
    ));
    txn.read_version -= 1;
    txn.transaction_properties = Some(Arc::new(HashMap::from([(
        APPEND_KEY.into(),
        "different".into(),
    )])));
    assert!(matches!(
        token.commit(base.clone(), txn).await,
        Err(Error::ConflictingKey)
    ));
    let overwrite = base.read_transaction().await.unwrap().unwrap();
    assert!(matches!(
        token.commit(base.clone(), overwrite).await,
        Err(Error::NotAppend)
    ));
    for dataset in [base, other] {
        assert_eq!(Dataset::open(dataset.uri()).await.unwrap().version_id(), 1);
    }
}

#[tokio::test]
async fn recover_without_restaging_or_rebasing() {
    let (_dir, base) = create().await;
    let token = AppendToken::new(&base, "logical-batch").unwrap();
    let other = AppendToken::new(&base, "other").unwrap();
    other
        .commit(base.clone(), stage(&base, 1).await)
        .await
        .unwrap();
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    assert_eq!(token.committed_version(&latest).await.unwrap(), None);
    let original = Arc::new(token.base_snapshot(&latest).await.unwrap());
    assert_eq!(original.version_id(), token.read_version());
    let staged = stage(&original, 2).await;
    token.commit(latest, staged).await.unwrap();
    // Deliberately use a stale handle, as a client would after a lost response.
    assert_eq!(token.committed_version(&base).await.unwrap(), Some(3));
    assert_eq!(other.committed_version(&base).await.unwrap(), Some(2));
    assert_eq!(
        Dataset::open(base.uri())
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn missing_history_is_not_a_negative_lookup() {
    let (dir, base) = create().await;
    let token = AppendToken::new(&base, "a").unwrap();
    token
        .commit(base.clone(), stage(&base, 1).await)
        .await
        .unwrap();
    let winner = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let other = AppendToken::new(&winner, "b").unwrap();
    other
        .commit(winner.clone(), stage(&winner, 2).await)
        .await
        .unwrap();
    let filename = winner.manifest_location().path.filename().unwrap();
    std::fs::remove_file(dir.path().join("_versions").join(filename)).unwrap();
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    assert!(token.committed_version(&latest).await.is_err());
    assert!(matches!(
        token.commit(latest, stage(&base, 1).await).await,
        Err(Error::Lance(_))
    ));
    assert_eq!(Dataset::open(base.uri()).await.unwrap().version_id(), 3);
}

#[tokio::test]
async fn resume_before_staging_and_after_lost_response() {
    let (_dir, base) = create().await;
    let key = "job/../partition 1";
    let PreparedAppend::Ready { token, .. } =
        AppendToken::prepare(base.clone(), key).await.unwrap()
    else {
        panic!()
    };
    // Crash before staging, then another writer advances HEAD.
    let other = AppendToken::new(&base, "other").unwrap();
    other
        .commit(base.clone(), stage(&base, 2).await)
        .await
        .unwrap();
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let PreparedAppend::Ready {
        token: restored,
        snapshot,
    } = AppendToken::prepare(latest.clone(), key).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(restored, token);
    assert_eq!(snapshot.version_id(), 1);
    let txn = stage(&snapshot, 3).await;
    assert_eq!(
        restored
            .commit_with(snapshot.clone(), txn.clone(), |builder| builder
                .with_skip_auto_cleanup(true))
            .await
            .unwrap(),
        Committed(3)
    );
    assert_eq!(
        token
            .commit_with(snapshot, txn, |builder| builder.with_max_retries(5))
            .await
            .unwrap(),
        AlreadyCommitted(3)
    );
    let head = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let next = AppendToken::new(&head, "next").unwrap();
    next.commit(head.clone(), stage(&head, 4).await)
        .await
        .unwrap();
    assert!(matches!(
        AppendToken::prepare(latest, key).await.unwrap(),
        PreparedAppend::AlreadyCommitted(3)
    ));
    assert_eq!(Dataset::open(base.uri()).await.unwrap().version_id(), 4);
}

#[tokio::test]
async fn racing_initializers_share_the_same_snapshot() {
    let (_dir, base) = create().await;
    let other = AppendToken::new(&base, "other").unwrap();
    other
        .commit(base.clone(), stage(&base, 2).await)
        .await
        .unwrap();
    let head = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let (left, right) = tokio::join!(
        AppendToken::prepare(base, "race"),
        AppendToken::prepare(head, "race")
    );
    let PreparedAppend::Ready {
        token: a,
        snapshot: x,
    } = left.unwrap()
    else {
        panic!()
    };
    let PreparedAppend::Ready {
        token: b,
        snapshot: y,
    } = right.unwrap()
    else {
        panic!()
    };
    assert_eq!(a, b);
    assert_eq!(x.version_id(), y.version_id());
    let (first, second) = tokio::join!(stage(&x, 7), stage(&y, 8));
    let (left, right) = tokio::join!(a.commit(x, first), b.commit(y, second));
    assert!(matches!(
        (left.unwrap(), right.unwrap()),
        (Committed(3), AlreadyCommitted(3)) | (AlreadyCommitted(3), Committed(3))
    ));
}

#[tokio::test]
async fn corrupt_checkpoint_is_never_replaced() {
    let (dir, base) = create().await;
    AppendToken::prepare(base.clone(), "one").await.unwrap();
    let only_entry = |path| {
        std::fs::read_dir(path)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path()
    };
    let path = only_entry(only_entry(dir.path().join("_append_keys/v1")));
    std::fs::write(&path, b"{").unwrap();
    assert!(matches!(
        AppendToken::prepare(base, "one").await,
        Err(Error::InvalidCheckpoint)
    ));
    assert_eq!(std::fs::read(path).unwrap(), b"{");
}

#[tokio::test]
async fn native_builder_options_and_idempotency_both_apply() {
    let (_dir, base) = create().await;
    let token = AppendToken::new(&base, "configured").unwrap();
    let txn = stage(&base, 1).await;
    // Lance disallows idempotency on detached commits. Ignoring the callback
    // or dropping the native idempotency setting would publish a version.
    let result = token
        .commit_with(base.clone(), txn, |builder| builder.with_detached(true))
        .await;
    assert!(matches!(result, Err(Error::Lance(_))));
    assert_eq!(base.latest_version_id().await.unwrap(), 1);
}

#[tokio::test]
async fn lazy_retry_skips_input_and_configuration_even_after_another_append() {
    use lance_idempotent_commit::append;
    let (_dir, base) = create().await;
    let outcome = append(base.clone(), "a", |snapshot| async move {
        Ok(stage(&snapshot, 1).await)
    })
    .await
    .unwrap();
    assert_eq!(outcome, Committed(2));
    assert_eq!(outcome.rows_committed(1), 1);
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let other = append(latest, "b", |snapshot| async move {
        Ok(stage(&snapshot, 1).await)
    })
    .await
    .unwrap();
    assert_eq!(other, Committed(3));
    let retry = append(base.clone(), "a", |_| async {
        panic!("must not read input")
    })
    .await
    .unwrap();
    assert_eq!(retry, AlreadyCommitted(2));
    assert_eq!(retry.rows_committed(1), 0);
    let prepared = AppendToken::prepare(base.clone(), "a").await.unwrap();
    assert!(prepared.snapshot().is_none());
    let replay = prepared
        .execute_with(
            |_| async { panic!("must not join workers") },
            |_| panic!("must not configure a commit"),
        )
        .await
        .unwrap();
    assert_eq!(replay, AlreadyCommitted(2));
    assert_eq!(base.latest_version_id().await.unwrap(), 3);
}

#[tokio::test]
async fn failed_staging_reuses_base_and_does_not_publish() {
    use lance_idempotent_commit::append;
    let (_dir, base) = create().await;
    let attempt = append(base.clone(), "retry", |_| async {
        Err(lance::Error::invalid_input("failed staging"))
    })
    .await;
    assert!(matches!(attempt, Err(Error::Lance(_))));
    assert_eq!(base.latest_version_id().await.unwrap(), 1);
    append(base.clone(), "other", |snapshot| async move {
        Ok(stage(&snapshot, 2).await)
    })
    .await
    .unwrap();
    let latest = Arc::new(Dataset::open(base.uri()).await.unwrap());
    let prepared = AppendToken::prepare(latest, "retry").await.unwrap();
    let snapshot = prepared.snapshot().unwrap().clone();
    assert_eq!(snapshot.version_id(), 1);
    let txn = stage(&snapshot, 1).await;
    let outcome = prepared
        .execute_with(
            |original| async move {
                assert!(Arc::ptr_eq(&snapshot, &original));
                Ok(txn)
            },
            |builder| builder.with_skip_auto_cleanup(true),
        )
        .await
        .unwrap();
    assert_eq!(outcome, Committed(3));
}
