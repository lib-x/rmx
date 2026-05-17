use std::time::Duration;

use rmx::{
    InProcessBackend, MemoryStore, RunOptions, SessionEvent, SessionManager, SessionOptions,
};

async fn manager() -> SessionManager {
    SessionManager::builder()
        .backend(InProcessBackend::new(MemoryStore::new()))
        .build()
        .await
        .expect("manager builds")
}

fn sh_options() -> SessionOptions {
    SessionOptions {
        shell: Some("/bin/sh".into()),
        ..SessionOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_input_and_reads_output() {
    let manager = manager().await;
    let session = manager
        .get_or_create("pty-output", sh_options())
        .await
        .expect("session");
    let mut events = session.subscribe().await.expect("subscribe");

    session
        .write_input("echo rmx-marker\r")
        .await
        .expect("write");

    let mut seen = Vec::new();
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            event = events.recv() => {
                if let SessionEvent::Output { bytes } = event.expect("event") {
                    seen.extend(bytes);
                    if String::from_utf8_lossy(&seen).contains("rmx-marker") {
                        break;
                    }
                }
            }
            () = &mut deadline => panic!("timed out waiting for marker"),
        }
    }

    let history = session.history().await.expect("history");
    assert!(String::from_utf8_lossy(&history.bytes).contains("rmx-marker"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resize_and_close_are_observable() {
    let manager = manager().await;
    let session = manager
        .get_or_create("pty-resize", sh_options())
        .await
        .expect("session");

    session.resize(30, 120).await.expect("resize");
    session.close().await.expect("close");
    assert!(session.write_input("echo nope\n").await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_waits_for_command_completion() {
    let manager = manager().await;
    let session = manager
        .get_or_create("pty-run", sh_options())
        .await
        .expect("session");

    let task = session
        .run(RunOptions::new("echo run-marker").with_timeout(Duration::from_secs(5)))
        .await
        .expect("run starts");
    let status = task.wait().await.expect("task completes");
    assert_eq!(status.exit_code, Some(0));
    assert!(
        String::from_utf8_lossy(&session.history().await.expect("history").bytes)
            .contains("run-marker")
    );
}
