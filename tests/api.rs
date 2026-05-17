use std::sync::Arc;

use rmx::{InProcessBackend, MemoryStore, RunOptions, SessionManager, SessionOptions};

#[tokio::test]
async fn manager_is_arc_state_friendly() {
    let manager = SessionManager::builder()
        .backend(InProcessBackend::new(MemoryStore::new()))
        .build()
        .await
        .expect("manager builds");

    let state: Arc<SessionManager> = Arc::new(manager);
    let session = state
        .get_or_create("api-shape", SessionOptions::default())
        .await
        .expect("session can be created");

    let cloned = session.clone();
    let task = tokio::spawn(async move {
        let _ = cloned.history().await;
    });

    task.await.expect("handle is Send");
}

#[tokio::test]
async fn manager_lists_and_gets_sessions() {
    let manager = SessionManager::builder()
        .backend(InProcessBackend::new(MemoryStore::new()))
        .build()
        .await
        .expect("manager builds");

    manager
        .get_or_create("listable", SessionOptions::default())
        .await
        .expect("session created");

    let sessions = manager.list().await.expect("sessions listed");
    assert!(
        sessions
            .iter()
            .any(|metadata| metadata.id.as_str() == "listable")
    );

    manager.get("listable").await.expect("session get succeeds");
}

#[test]
fn run_options_constructor_sets_command() {
    let options = RunOptions::new("echo hello");
    assert_eq!(options.command, "echo hello");
    assert!(options.timeout.is_none());
}
