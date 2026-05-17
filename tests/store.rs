use std::time::Duration;

use bytes::Bytes;
use rmx::history::HistoryBuffer;
use rmx::store::{SessionMetadata, SessionStatus, SessionStore, TaskRecord};
use rmx::{FileStore, MemoryStore, RunOptions, SessionId, SessionOptions};

#[test]
fn session_id_rejects_unsafe_names() {
    for raw in ["", ".", "..", "a/b", "a\0b"] {
        assert!(SessionId::new(raw).is_err(), "{raw:?} should be rejected");
    }
}

#[test]
fn session_id_accepts_plain_names() {
    let id = SessionId::new("dev-shell_01").expect("valid id");
    assert_eq!(id.as_str(), "dev-shell_01");
    assert_eq!(id.to_string(), "dev-shell_01");
}

#[test]
fn option_defaults_are_webshell_friendly() {
    let session = SessionOptions::default();
    assert_eq!(session.rows, 24);
    assert_eq!(session.cols, 80);
    assert_eq!(session.history_limit_bytes, 1024 * 1024);
    assert!(session.env.is_empty());

    let run = RunOptions::new("cargo test").with_timeout(Duration::from_secs(5));
    assert_eq!(run.command, "cargo test");
    assert_eq!(run.timeout, Some(Duration::from_secs(5)));
}

#[test]
fn history_buffer_keeps_newest_bytes() {
    let mut history = HistoryBuffer::new(5);
    history.push(Bytes::from_static(b"abc"));
    history.push(Bytes::from_static(b"def"));
    let snapshot = history.snapshot();
    assert_eq!(&snapshot.bytes[..], b"bcdef");
    assert!(snapshot.truncated);
}

#[tokio::test]
async fn memory_store_round_trips_metadata_history_and_tasks() {
    let store = MemoryStore::new();
    let id = SessionId::new("mem").expect("valid id");
    let metadata = SessionMetadata::new(id.clone(), SessionOptions::default());

    store
        .save_metadata(metadata.clone())
        .await
        .expect("save metadata");
    store
        .append_history(&id, Bytes::from_static(b"hello"))
        .await
        .expect("append history");
    store
        .append_task(&id, TaskRecord::started(1, "echo hello"))
        .await
        .expect("append task");

    assert_eq!(
        store
            .load_metadata(&id)
            .await
            .expect("metadata")
            .unwrap()
            .id,
        id
    );
    assert_eq!(
        &store.read_history(&id).await.expect("history").bytes[..],
        b"hello"
    );
    assert_eq!(store.load_tasks(&id).await.expect("tasks").len(), 1);
}

#[tokio::test]
async fn file_store_round_trips_metadata_history_and_tasks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FileStore::new(dir.path()).expect("file store");
    let id = SessionId::new("file").expect("valid id");
    let mut metadata = SessionMetadata::new(id.clone(), SessionOptions::default());
    metadata.status = SessionStatus::Running;

    store.save_metadata(metadata).await.expect("save metadata");
    store
        .append_history(&id, Bytes::from_static(b"file-history"))
        .await
        .expect("append history");
    store
        .append_task(&id, TaskRecord::finished(7, Some(0)))
        .await
        .expect("append task");

    let reopened = FileStore::new(dir.path()).expect("reopen file store");
    assert_eq!(reopened.list_metadata().await.expect("list").len(), 1);
    assert_eq!(
        &reopened.read_history(&id).await.expect("history").bytes[..],
        b"file-history"
    );
    assert_eq!(reopened.load_tasks(&id).await.expect("tasks").len(), 1);
}
