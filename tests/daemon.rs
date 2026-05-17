use std::time::Duration;

use rmx::{DaemonBackend, FileStore, SessionEvent, SessionManager, SessionOptions};

async fn daemon_manager(root: &std::path::Path) -> SessionManager {
    let store = FileStore::new(root).expect("store");
    let backend = DaemonBackend::builder()
        .store(store)
        .daemon_exe(env!("CARGO_BIN_EXE_rmx-daemon"))
        .auto_spawn(true)
        .build()
        .await
        .expect("daemon backend");

    SessionManager::builder()
        .backend(backend)
        .build()
        .await
        .expect("manager")
}

fn sh_options() -> SessionOptions {
    SessionOptions {
        shell: Some("/bin/sh".into()),
        ..SessionOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_sessions_survive_manager_rebuild() {
    let dir = tempfile::tempdir().expect("tempdir");

    let manager = daemon_manager(dir.path()).await;
    let session = manager
        .get_or_create("daemon-live", sh_options())
        .await
        .expect("session");
    session
        .write_input("echo daemon-marker\r")
        .await
        .expect("write");
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(manager);

    let manager = daemon_manager(dir.path()).await;
    let session = manager.get("daemon-live").await.expect("reconnect session");
    let history = session.history().await.expect("history");
    assert!(String::from_utf8_lossy(&history.bytes).contains("daemon-marker"));

    let mut events = session.subscribe().await.expect("subscribe");
    session
        .write_input("echo daemon-still-live\r")
        .await
        .expect("write live");
    let mut seen = Vec::new();
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            event = events.recv() => {
                if let SessionEvent::Output { bytes } = event.expect("event") {
                    seen.extend(bytes);
                    if String::from_utf8_lossy(&seen).contains("daemon-still-live") {
                        break;
                    }
                }
            }
            () = &mut deadline => panic!("timed out waiting for live daemon output"),
        }
    }
}
