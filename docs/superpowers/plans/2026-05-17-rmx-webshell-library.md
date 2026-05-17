# rmx WebShell Library Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first usable `rmx` library slice for Axum WebShell usage, including stable public API, FileStore persistence, in-process PTY sessions, and daemon-backed session reconnect.

**Architecture:** Public callers use `SessionManager` and `SessionHandle` regardless of backend. `InProcessBackend` owns PTY runtime tasks in the current process. `DaemonBackend` talks to a companion `rmx-daemon` helper over a Unix socket; the helper owns live PTYs and writes metadata/history/task records through `FileStore`.

**Tech Stack:** Rust 2024, Tokio, portable-pty, Unix domain sockets, serde/serde_json, thiserror, bytes, async-trait, tempfile for tests.

---

## File Structure

- Modify `Cargo.toml`: add runtime, PTY, serialization, error, and test dependencies.
- Replace `src/lib.rs`: public exports and module tree.
- Create `src/error.rs`: `RmxError` and `RmxResult`.
- Create `src/id.rs`: `SessionId` validation.
- Create `src/options.rs`: `SessionOptions`, `RunOptions`, defaults.
- Create `src/events.rs`: `SessionEvent`, `SessionEvents`, `TaskId`, `TaskHandle`, `TaskStatus`.
- Create `src/history.rs`: bounded raw byte history buffer.
- Create `src/store/mod.rs`: `SessionStore`, metadata/task types, re-exports.
- Create `src/store/memory.rs`: in-memory store for tests and embedded usage.
- Create `src/store/file.rs`: durable file-backed store.
- Create `src/backend/mod.rs`: `SessionBackend` and `SessionControl` traits.
- Create `src/backend/manager.rs`: `SessionManager` and builder.
- Create `src/backend/in_process.rs`: in-process registry backend.
- Create `src/backend/session.rs`: `SessionHandle` wrapper over `SessionControl`.
- Create `src/runtime/mod.rs`: runtime exports.
- Create `src/runtime/pty.rs`: portable-pty session runtime.
- Create `src/runtime/task.rs`: command marker generation and task completion parsing.
- Create `src/daemon/mod.rs`: daemon exports and entrypoint.
- Create `src/daemon/protocol.rs`: JSON IPC request/response/event messages.
- Create `src/daemon/server.rs`: Unix socket daemon server.
- Create `src/daemon/client.rs`: daemon client backend implementation.
- Create `src/bin/rmx-daemon.rs`: companion helper process entrypoint.
- Create `tests/api.rs`: public API shape tests.
- Create `tests/store.rs`: `SessionId`, `HistoryBuffer`, `MemoryStore`, and `FileStore` behavior.
- Create `tests/in_process.rs`: in-process PTY behavior.
- Create `tests/daemon.rs`: daemon reconnect behavior.

## Task 1: Crate Dependencies And Public Skeleton

**Files:**
- Modify: `Cargo.toml`
- Replace: `src/lib.rs`
- Create: `src/error.rs`
- Create: `tests/api.rs`

- [ ] **Step 1: Write the API shape test**

Create `tests/api.rs`:

```rust
use std::sync::Arc;

use rmx::{
    InProcessBackend, MemoryStore, RunOptions, SessionManager, SessionOptions,
};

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

#[test]
fn run_options_constructor_sets_command() {
    let options = RunOptions::new("echo hello");
    assert_eq!(options.command, "echo hello");
    assert!(options.timeout.is_none());
}
```

- [ ] **Step 2: Run the API test and verify it fails**

Run: `cargo test --test api`

Expected: FAIL with unresolved imports such as `no InProcessBackend in the root`.

- [ ] **Step 3: Add dependencies and skeleton exports**

Modify `Cargo.toml`:

```toml
[package]
name = "rmx"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"

[dependencies]
async-trait = "0.1.89"
bytes = "1.11.1"
portable-pty = "0.9.0"
serde = { version = "1.0.228", features = ["derive"] }
serde_json = "1.0.149"
thiserror = "2.0.18"
tokio = { version = "1.52.3", features = ["fs", "io-util", "macros", "net", "process", "rt", "rt-multi-thread", "sync", "time"] }
uuid = { version = "1.23.1", features = ["v4", "serde"] }

[dev-dependencies]
tempfile = "3.27.0"

[lints.rust]
unsafe_code = "warn"

[lints.clippy]
all = "warn"
pedantic = "warn"
```

Replace `src/lib.rs`:

```rust
pub mod backend;
pub mod daemon;
pub mod error;
pub mod events;
pub mod history;
pub mod id;
pub mod options;
pub mod runtime;
pub mod store;

pub use backend::{InProcessBackend, SessionHandle, SessionManager};
pub use daemon::DaemonBackend;
pub use error::{RmxError, RmxResult};
pub use events::{SessionEvent, SessionEvents, TaskHandle, TaskId, TaskStatus};
pub use id::SessionId;
pub use options::{RunOptions, SessionOptions};
pub use store::{FileStore, MemoryStore};
```

Create `src/error.rs`:

```rust
use crate::SessionId;

pub type RmxResult<T> = Result<T, RmxError>;

#[derive(thiserror::Error, Debug)]
pub enum RmxError {
    #[error("session not found: {0}")]
    SessionNotFound(SessionId),
    #[error("session already exists: {0}")]
    SessionAlreadyExists(SessionId),
    #[error("invalid session id: {0}")]
    InvalidSessionId(String),
    #[error("pty error: {0}")]
    Pty(#[from] std::io::Error),
    #[error("backend error: {0}")]
    Backend(String),
    #[error("store error: {0}")]
    Store(String),
    #[error("operation timed out")]
    Timeout,
    #[error("session is closed")]
    SessionClosed,
    #[error("daemon is unavailable")]
    DaemonUnavailable,
}
```

- [ ] **Step 4: Run the API test and verify the expected next failure**

Run: `cargo test --test api`

Expected: FAIL with missing modules such as `file not found for module backend`.

- [ ] **Step 5: Commit skeleton**

Run:

```bash
git add Cargo.toml src/lib.rs src/error.rs tests/api.rs
git commit -m "feat: add rmx public skeleton"
```

## Task 2: Core Types, SessionId, Events, And Options

**Files:**
- Create: `src/id.rs`
- Create: `src/options.rs`
- Create: `src/events.rs`
- Update: `tests/store.rs`
- Update: `src/lib.rs`

- [ ] **Step 1: Write core type tests**

Create `tests/store.rs`:

```rust
use std::time::Duration;

use rmx::{RunOptions, SessionId, SessionOptions};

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
```

- [ ] **Step 2: Run tests and verify they fail**

Run: `cargo test --test store session_id option_defaults`

Expected: FAIL with missing `id`, `options`, or type definitions.

- [ ] **Step 3: Implement core type files**

Create `src/id.rs`:

```rust
use std::fmt;
use std::str::FromStr;

use crate::{RmxError, RmxResult};

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, serde::Deserialize, serde::Serialize)]
pub struct SessionId(String);

impl SessionId {
    pub fn new(raw: impl AsRef<str>) -> RmxResult<Self> {
        let raw = raw.as_ref();
        if raw.is_empty()
            || raw == "."
            || raw == ".."
            || raw.contains('/')
            || raw.as_bytes().contains(&0)
        {
            return Err(RmxError::InvalidSessionId(raw.to_string()));
        }
        Ok(Self(raw.to_string()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SessionId {
    type Err = RmxError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}
```

Create `src/options.rs`:

```rust
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SessionOptions {
    pub shell: Option<PathBuf>,
    pub cwd: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub rows: u16,
    pub cols: u16,
    pub history_limit_bytes: usize,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            shell: None,
            cwd: None,
            env: HashMap::new(),
            rows: 24,
            cols: 80,
            history_limit_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct RunOptions {
    pub command: String,
    pub timeout: Option<Duration>,
}

impl RunOptions {
    #[must_use]
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            timeout: None,
        }
    }

    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}
```

Create `src/events.rs`:

```rust
use bytes::Bytes;
use tokio::sync::{broadcast, oneshot};

use crate::{RmxError, RmxResult};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Deserialize, serde::Serialize)]
pub struct TaskId(pub(crate) u64);

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub enum SessionEvent {
    Output { bytes: Vec<u8> },
    Resized { rows: u16, cols: u16 },
    TaskStarted { task_id: TaskId, command: String },
    TaskFinished { task_id: TaskId, exit_code: Option<i32> },
    Exited { status: Option<i32> },
}

impl SessionEvent {
    #[must_use]
    pub fn output(bytes: impl Into<Bytes>) -> Self {
        Self::Output {
            bytes: bytes.into().to_vec(),
        }
    }
}

pub struct SessionEvents {
    receiver: broadcast::Receiver<SessionEvent>,
}

impl SessionEvents {
    pub(crate) fn new(receiver: broadcast::Receiver<SessionEvent>) -> Self {
        Self { receiver }
    }

    pub async fn recv(&mut self) -> RmxResult<SessionEvent> {
        self.receiver
            .recv()
            .await
            .map_err(|_| RmxError::SessionClosed)
    }
}

pub struct TaskStatus {
    pub task_id: TaskId,
    pub exit_code: Option<i32>,
}

pub struct TaskHandle {
    receiver: oneshot::Receiver<TaskStatus>,
    timeout: Option<std::time::Duration>,
}

impl TaskHandle {
    pub(crate) fn new(receiver: oneshot::Receiver<TaskStatus>, timeout: Option<std::time::Duration>) -> Self {
        Self { receiver, timeout }
    }

    pub async fn wait(self) -> RmxResult<TaskStatus> {
        if let Some(timeout) = self.timeout {
            tokio::time::timeout(timeout, self.receiver)
                .await
                .map_err(|_| RmxError::Timeout)?
                .map_err(|_| RmxError::SessionClosed)
        } else {
            self.receiver.await.map_err(|_| RmxError::SessionClosed)
        }
    }
}
```

- [ ] **Step 4: Run core tests and verify they pass**

Run: `cargo test --test store session_id option_defaults`

Expected: PASS for the three tests in this task after the module files referenced by `src/lib.rs` exist with the concrete types introduced so far.

- [ ] **Step 5: Commit core types**

Run:

```bash
git add src/id.rs src/options.rs src/events.rs tests/store.rs
git commit -m "feat: add rmx core types"
```

## Task 3: HistoryBuffer, Store Trait, MemoryStore, And FileStore

**Files:**
- Create: `src/history.rs`
- Create: `src/store/mod.rs`
- Create: `src/store/memory.rs`
- Create: `src/store/file.rs`
- Update: `tests/store.rs`

- [ ] **Step 1: Add behavior tests for history and stores**

Append to `tests/store.rs`:

```rust
use bytes::Bytes;
use rmx::history::HistoryBuffer;
use rmx::store::{SessionMetadata, SessionStatus, SessionStore, TaskRecord};
use rmx::{FileStore, MemoryStore, SessionEvent};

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

    store.save_metadata(metadata.clone()).await.expect("save metadata");
    store.append_history(&id, Bytes::from_static(b"hello")).await.expect("append history");
    store
        .append_task(&id, TaskRecord::started(1, "echo hello"))
        .await
        .expect("append task");

    assert_eq!(store.load_metadata(&id).await.expect("metadata").unwrap().id, id);
    assert_eq!(&store.read_history(&id).await.expect("history").bytes[..], b"hello");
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
    store.append_history(&id, Bytes::from_static(b"file-history")).await.expect("append history");
    store
        .append_task(&id, TaskRecord::finished(7, Some(0)))
        .await
        .expect("append task");

    let reopened = FileStore::new(dir.path()).expect("reopen file store");
    assert_eq!(reopened.list_metadata().await.expect("list").len(), 1);
    assert_eq!(&reopened.read_history(&id).await.expect("history").bytes[..], b"file-history");
    assert_eq!(reopened.load_tasks(&id).await.expect("tasks").len(), 1);
}
```

- [ ] **Step 2: Run store tests and verify they fail**

Run: `cargo test --test store`

Expected: FAIL with unresolved `HistoryBuffer`, `SessionStore`, `MemoryStore`, or `FileStore`.

- [ ] **Step 3: Implement `HistoryBuffer`**

Create `src/history.rs` with a bounded `VecDeque<u8>` implementation. It must provide:

```rust
impl HistoryBuffer {
    pub fn new(limit: usize) -> Self;
    pub fn push(&mut self, bytes: bytes::Bytes);
    pub fn snapshot(&self) -> HistorySnapshot;
}
```

The `push` method appends bytes and drops from the front until `len <= limit`; dropping any byte sets `truncated = true`.

- [ ] **Step 4: Implement store types and MemoryStore**

Create `src/store/mod.rs` with:

```rust
#[async_trait::async_trait]
pub trait SessionStore: Clone + Send + Sync + 'static {
    async fn save_metadata(&self, metadata: SessionMetadata) -> RmxResult<()>;
    async fn load_metadata(&self, id: &SessionId) -> RmxResult<Option<SessionMetadata>>;
    async fn list_metadata(&self) -> RmxResult<Vec<SessionMetadata>>;
    async fn append_history(&self, id: &SessionId, bytes: bytes::Bytes) -> RmxResult<()>;
    async fn read_history(&self, id: &SessionId) -> RmxResult<HistorySnapshot>;
    async fn append_task(&self, id: &SessionId, task: TaskRecord) -> RmxResult<()>;
    async fn load_tasks(&self, id: &SessionId) -> RmxResult<Vec<TaskRecord>>;
}
```

`SessionMetadata` includes `schema_version`, `id`, `options`, `status`, `created_at_ms`, and `updated_at_ms`. `TaskRecord` includes `task_id`, `kind`, `command`, `exit_code`, and `timestamp_ms`.

Create `src/store/memory.rs` with `Arc<tokio::sync::RwLock<HashMap<SessionId, StoredSession>>>`.

- [ ] **Step 5: Implement FileStore**

Create `src/store/file.rs` with:

```rust
#[derive(Clone, Debug)]
pub struct FileStore {
    root: std::sync::Arc<std::path::PathBuf>,
}
```

Behavior:

- `FileStore::new(root)` creates `daemon/` and `sessions/`.
- Metadata path is `sessions/<session-id>/meta.json`.
- History path is `sessions/<session-id>/history.bin`.
- Task journal path is `sessions/<session-id>/tasks.jsonl`.
- `save_metadata` writes `meta.json.tmp` then renames it to `meta.json`.
- `append_history` appends bytes with `tokio::fs::OpenOptions`.
- `read_history` reads `history.bin`, trims to `history_limit_bytes`, and sets `truncated` when the file was larger.
- `append_task` writes one JSON line.
- `load_tasks` parses each non-empty line.

- [ ] **Step 6: Run store tests and verify they pass**

Run: `cargo test --test store`

Expected: PASS.

- [ ] **Step 7: Commit stores**

Run:

```bash
git add src/history.rs src/store tests/store.rs
git commit -m "feat: add session stores"
```

## Task 4: Backend Traits, SessionManager, And InProcess Registry

**Files:**
- Create: `src/backend/mod.rs`
- Create: `src/backend/manager.rs`
- Create: `src/backend/session.rs`
- Create: `src/backend/in_process.rs`
- Update: `tests/api.rs`

- [ ] **Step 1: Add manager behavior tests**

Append to `tests/api.rs`:

```rust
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
    assert!(sessions.iter().any(|metadata| metadata.id.as_str() == "listable"));

    manager.get("listable").await.expect("session get succeeds");
}
```

- [ ] **Step 2: Run API tests and verify they fail**

Run: `cargo test --test api manager_lists_and_gets_sessions`

Expected: FAIL with missing `SessionManager::builder`, `InProcessBackend::new`, or `manager.list`.

- [ ] **Step 3: Implement backend traits and session wrapper**

Create traits in `src/backend/mod.rs`:

```rust
#[async_trait::async_trait]
pub trait SessionBackend: Send + Sync + 'static {
    async fn get_or_create(&self, id: SessionId, options: SessionOptions) -> RmxResult<SessionHandle>;
    async fn get(&self, id: SessionId) -> RmxResult<SessionHandle>;
    async fn list(&self) -> RmxResult<Vec<SessionMetadata>>;
    async fn close(&self, id: SessionId) -> RmxResult<()>;
}

#[async_trait::async_trait]
pub trait SessionControl: Send + Sync + 'static {
    async fn write_input(&self, bytes: bytes::Bytes) -> RmxResult<()>;
    async fn resize(&self, rows: u16, cols: u16) -> RmxResult<()>;
    async fn subscribe(&self) -> RmxResult<SessionEvents>;
    async fn history(&self) -> RmxResult<HistorySnapshot>;
    async fn run(&self, options: RunOptions) -> RmxResult<TaskHandle>;
    async fn interrupt(&self) -> RmxResult<()>;
    async fn close(&self) -> RmxResult<()>;
}
```

Create `SessionHandle` as `Arc<dyn SessionControl>` wrapper and forward all methods.

- [ ] **Step 4: Implement SessionManager builder**

Create `SessionManager` with:

```rust
pub struct SessionManager {
    backend: std::sync::Arc<dyn SessionBackend>,
}
```

The builder stores a concrete backend and `build().await` returns `SessionManager`.

- [ ] **Step 5: Implement InProcessBackend registry without PTY spawn**

Create `InProcessBackend<S: SessionStore>` storing:

```rust
store: S,
sessions: Arc<RwLock<HashMap<SessionId, SessionHandle>>>,
```

For this task, create minimal registry sessions that publish no PTY output but satisfy list/get/close/history through the store. Task 5 replaces this temporary registry-only session object with the real PTY runtime.

- [ ] **Step 6: Run API tests and verify they pass except PTY-specific tests**

Run: `cargo test --test api`

Expected: PASS for API shape and manager list/get tests.

- [ ] **Step 7: Commit backend shell**

Run:

```bash
git add src/backend tests/api.rs
git commit -m "feat: add session manager and in-process registry"
```

## Task 5: In-Process PTY Runtime

**Files:**
- Create: `src/runtime/mod.rs`
- Create: `src/runtime/pty.rs`
- Update: `src/backend/in_process.rs`
- Create: `tests/in_process.rs`

- [ ] **Step 1: Write in-process PTY behavior tests**

Create `tests/in_process.rs`:

```rust
use std::time::Duration;

use rmx::{InProcessBackend, MemoryStore, SessionEvent, SessionManager, SessionOptions};

async fn manager() -> SessionManager {
    SessionManager::builder()
        .backend(InProcessBackend::new(MemoryStore::new()))
        .build()
        .await
        .expect("manager builds")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_input_and_reads_output() {
    let manager = manager().await;
    let session = manager
        .get_or_create("pty-output", SessionOptions::default())
        .await
        .expect("session");
    let mut events = session.subscribe().await.expect("subscribe");

    session.write_input("echo rmx-marker\n").await.expect("write");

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
        .get_or_create("pty-resize", SessionOptions::default())
        .await
        .expect("session");

    session.resize(30, 120).await.expect("resize");
    session.close().await.expect("close");
    assert!(session.write_input("echo nope\n").await.is_err());
}
```

- [ ] **Step 2: Run in-process tests and verify they fail**

Run: `cargo test --test in_process`

Expected: FAIL because the registry-only session object does not spawn PTYs or emit output.

- [ ] **Step 3: Implement PTY runtime**

Create `src/runtime/pty.rs` with:

- `PtySession::spawn(id, options, store) -> RmxResult<Arc<PtySession>>`.
- A portable-pty shell spawn using `portable_pty::native_pty_system()`.
- A blocking reader thread that sends PTY bytes into a Tokio unbounded channel.
- A Tokio output task that appends history to store and publishes `SessionEvent::Output`.
- A Tokio command task handling `Write`, `Resize`, `Interrupt`, and `Close`.
- `PtySession` implements `SessionControl`.

Use `SessionOptions.shell`, then `$SHELL`, then `/bin/sh`.

- [ ] **Step 4: Wire InProcessBackend to PtySession**

Replace registry-only session creation in `src/backend/in_process.rs` with `PtySession::spawn`.

- [ ] **Step 5: Run in-process tests and verify they pass**

Run: `cargo test --test in_process`

Expected: PASS.

- [ ] **Step 6: Commit PTY runtime**

Run:

```bash
git add src/runtime src/backend/in_process.rs tests/in_process.rs
git commit -m "feat: add in-process pty runtime"
```

## Task 6: Shell Run Tasks

**Files:**
- Create: `src/runtime/task.rs`
- Update: `src/runtime/pty.rs`
- Update: `tests/in_process.rs`

- [ ] **Step 1: Add task completion test**

Append to `tests/in_process.rs`:

```rust
use rmx::RunOptions;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_waits_for_command_completion() {
    let manager = manager().await;
    let session = manager
        .get_or_create("pty-run", SessionOptions::default())
        .await
        .expect("session");

    let task = session
        .run(RunOptions::new("echo run-marker").with_timeout(Duration::from_secs(5)))
        .await
        .expect("run starts");
    let status = task.wait().await.expect("task completes");

    assert_eq!(status.exit_code, Some(0));
    assert!(String::from_utf8_lossy(&session.history().await.expect("history").bytes).contains("run-marker"));
}
```

- [ ] **Step 2: Run the task test and verify it fails**

Run: `cargo test --test in_process run_waits_for_command_completion`

Expected: FAIL because `run` is not implemented or never completes.

- [ ] **Step 3: Implement task marker utilities**

Create `src/runtime/task.rs` with:

```rust
pub const MARKER_PREFIX: &str = "__RMX_TASK_DONE__:";

pub fn shell_command_with_marker(task_id: u64, command: &str) -> String {
    format!("{command}\nprintf '\\r\\n{MARKER_PREFIX}{task_id}:%s\\r\\n' \"$?\"\n")
}

pub fn parse_marker(text: &str) -> Option<(u64, Option<i32>)>;
```

`parse_marker` finds lines shaped `__RMX_TASK_DONE__:<id>:<exit-code>` and returns parsed values.

- [ ] **Step 4: Implement `PtySession::run`**

`run` allocates the next task id, creates a oneshot sender, appends a started `TaskRecord`, publishes `TaskStarted`, writes the marker-wrapped shell command, and returns `TaskHandle`. The output task calls `parse_marker` on recent text, completes the oneshot, appends a finished `TaskRecord`, and publishes `TaskFinished`.

- [ ] **Step 5: Run task test and verify it passes**

Run: `cargo test --test in_process run_waits_for_command_completion`

Expected: PASS.

- [ ] **Step 6: Commit task running**

Run:

```bash
git add src/runtime/task.rs src/runtime/pty.rs tests/in_process.rs
git commit -m "feat: add shell task execution"
```

## Task 7: Daemon IPC Protocol, Server, Client Backend, And Helper

**Files:**
- Create: `src/daemon/mod.rs`
- Create: `src/daemon/protocol.rs`
- Create: `src/daemon/server.rs`
- Create: `src/daemon/client.rs`
- Create: `src/bin/rmx-daemon.rs`
- Create: `tests/daemon.rs`

- [ ] **Step 1: Write daemon reconnect test**

Create `tests/daemon.rs`:

```rust
use std::time::Duration;

use rmx::{DaemonBackend, FileStore, SessionEvent, SessionManager, SessionOptions};

async fn daemon_manager(root: &std::path::Path) -> SessionManager {
    let store = FileStore::new(root).expect("store");
    let backend = DaemonBackend::builder()
        .store(store)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_sessions_survive_manager_rebuild() {
    let dir = tempfile::tempdir().expect("tempdir");

    let manager = daemon_manager(dir.path()).await;
    let session = manager
        .get_or_create("daemon-live", SessionOptions::default())
        .await
        .expect("session");
    session.write_input("echo daemon-marker\n").await.expect("write");
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(manager);

    let manager = daemon_manager(dir.path()).await;
    let session = manager.get("daemon-live").await.expect("reconnect session");
    let history = session.history().await.expect("history");
    assert!(String::from_utf8_lossy(&history.bytes).contains("daemon-marker"));

    let mut events = session.subscribe().await.expect("subscribe");
    session.write_input("echo daemon-still-live\n").await.expect("write live");

    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            event = events.recv() => {
                if let SessionEvent::Output { bytes } = event.expect("event") {
                    if String::from_utf8_lossy(&bytes).contains("daemon-still-live") {
                        break;
                    }
                }
            }
            () = &mut deadline => panic!("timed out waiting for live daemon output"),
        }
    }
}
```

- [ ] **Step 2: Run daemon test and verify it fails**

Run: `cargo test --test daemon`

Expected: FAIL with missing `DaemonBackend` implementation.

- [ ] **Step 3: Implement protocol messages**

Create `src/daemon/protocol.rs` with serde enums:

```rust
pub enum DaemonRequest {
    GetOrCreate { id: SessionId, options: SessionOptions },
    Get { id: SessionId },
    List,
    WriteInput { id: SessionId, bytes: Vec<u8> },
    Resize { id: SessionId, rows: u16, cols: u16 },
    History { id: SessionId },
    Run { id: SessionId, options: RunOptions },
    WaitTask { id: SessionId, task_id: TaskId },
    Interrupt { id: SessionId },
    Close { id: SessionId },
    Subscribe { id: SessionId },
}

pub enum DaemonResponse {
    Ok,
    Session { metadata: SessionMetadata },
    Sessions { sessions: Vec<SessionMetadata> },
    History { snapshot: HistorySnapshot },
    Task { task_id: TaskId },
    TaskStatus { status: TaskStatus },
    Error { message: String },
}
```

Use newline-delimited JSON over Unix streams. For `Subscribe`, the server writes serialized `SessionEvent` lines until the receiver closes.

- [ ] **Step 4: Implement daemon server**

Create `src/daemon/server.rs`:

- Remove stale socket before binding.
- Build `InProcessBackend<FileStore>` inside the daemon process.
- Accept Unix connections.
- Read one JSON request line.
- Dispatch manager/session operations.
- Stream events for `Subscribe`.

Expose:

```rust
pub async fn serve(store: FileStore) -> RmxResult<()>;
```

- [ ] **Step 5: Implement daemon client backend**

Create `src/daemon/client.rs`:

- `DaemonBackend::builder().store(store).auto_spawn(bool).build().await`.
- Socket path comes from `FileStore::daemon_socket_path()`.
- If socket connect fails and `auto_spawn` is true, spawn `rmx-daemon --store <root>` from `RMX_DAEMON_EXE`, from `std::env::current_exe()` sibling `rmx-daemon`, or from `PATH`.
- Implement `SessionBackend` by sending protocol requests.
- Implement daemon `SessionControl` by sending per-session requests.
- Implement `subscribe` by opening a `Subscribe` connection and forwarding event lines to a local broadcast receiver.

- [ ] **Step 6: Implement helper binary**

Create `src/bin/rmx-daemon.rs`:

```rust
#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let flag = args.next().ok_or("expected --store")?;
    if flag != "--store" {
        return Err("expected --store".into());
    }
    let root = args.next().ok_or("expected store root")?;
    let store = rmx::FileStore::new(root)?;
    rmx::daemon::serve(store).await?;
    Ok(())
}
```

- [ ] **Step 7: Run daemon test and verify it passes**

Run: `cargo test --test daemon`

Expected: PASS. If the helper cannot be found from tests, set `RMX_DAEMON_EXE` inside the test using `env!("CARGO_BIN_EXE_rmx-daemon")`.

- [ ] **Step 8: Commit daemon backend**

Run:

```bash
git add src/daemon src/bin/rmx-daemon.rs tests/daemon.rs
git commit -m "feat: add daemon-backed sessions"
```

## Task 8: Verification And Cleanup

**Files:**
- Modify only files needed to fix verification failures.

- [ ] **Step 1: Run formatting**

Run: `cargo fmt --all -- --check`

Expected: PASS. If it fails, run `cargo fmt --all`, inspect the diff, and rerun the check.

- [ ] **Step 2: Run clippy**

Run: `cargo clippy --all-targets --all-features -- -D warnings`

Expected: PASS. Fix concrete warnings without broad `allow` attributes.

- [ ] **Step 3: Run tests**

Run: `cargo test --all-targets`

Expected: PASS for unit, API, store, in-process, and daemon tests.

- [ ] **Step 4: Review requirements against spec**

Check `docs/superpowers/specs/2026-05-17-rmx-webshell-library-design.md` and confirm these are implemented:

- Public API: `SessionManager`, `SessionHandle`, `SessionOptions`, `RunOptions`, `SessionEvent`, `TaskHandle`.
- Store layer: `MemoryStore` and `FileStore`.
- In-process backend: PTY spawn, input, output, resize, history, close.
- Daemon backend: helper process, Unix socket IPC, reconnect to live sessions.
- WebSocket support path: `history()` then `subscribe()`, `write_input()`, `resize()`.

- [ ] **Step 5: Commit verification fixes**

If Step 1 through Step 4 required changes, run:

```bash
git add Cargo.toml src tests
git commit -m "fix: stabilize rmx implementation"
```

If no files changed, do not create an empty commit.
