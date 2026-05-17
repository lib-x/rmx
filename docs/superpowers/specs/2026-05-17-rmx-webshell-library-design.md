# rmx WebShell Library Design

## Goal

`rmx` is a Tokio-first Rust library for managing interactive PTY-backed shell sessions from an Axum WebShell backend. It exposes a stable API for WebSocket terminal clients and future AI agents while letting callers choose the session lifecycle strategy.

The primary target is a persistent WebShell profile:

- `DaemonBackend` keeps live PTY sessions outside the Axum process.
- `FileStore` persists session metadata, task journal entries, and bounded raw history.
- Axum can restart, rebuild `SessionManager`, reconnect to the daemon, list existing sessions, fetch history, and reattach WebSocket clients.

`InProcessBackend` remains available as a simpler non-persistent profile for tests and lightweight embedding.

## Non-Goals

- `rmx` will not implement an end-user CLI in the first version.
- `rmx` will not preserve zmx's Unix socket wire protocol.
- `rmx` will not make a live shell process persistent with files alone.
- `rmx` will not expose raw PTY file descriptors as part of the stable public API.
- `rmx` will not implement full terminal rendering, HTML history, or plain-text VT parsing in the first version.

## Core Persistence Rule

Two forms of persistence are separate:

1. Stored session data
   - Metadata, history, task records, and daemon registry files can be stored in files.
   - This lets callers recover lists, history, and known task state after restart.

2. Live PTY ownership
   - A running shell, process tree, and PTY file descriptor cannot be preserved by writing files.
   - Live sessions survive Axum restart only when an independent daemon or worker process keeps owning the PTY.

Therefore the durable WebShell profile is `DaemonBackend + FileStore`, not `InProcessBackend + FileStore`.

## Primary Consumers

- Axum WebShell handlers that store `Arc<SessionManager>` in application state.
- WebSocket tasks that bridge browser terminal input/output to a session.
- Future AI integrations that need to run commands, observe output, inspect history, interrupt tasks, and wait for completion.

## Architecture

The library has four layers:

1. Public API layer
   - Owns stable caller-facing types such as `SessionManager`, `SessionHandle`, `SessionId`, `SessionOptions`, `RunOptions`, `TaskHandle`, `SessionEvent`, and `HistorySnapshot`.
   - Keeps API objects `Send + Sync` friendly for Axum state and Tokio tasks.

2. Backend layer
   - Defines session lifecycle behavior.
   - `DaemonBackend` connects to or starts a local daemon that owns live PTY sessions.
   - `InProcessBackend` owns sessions inside the current process and is not restart-persistent.

3. Store layer
   - Defines persisted state behavior separately from live PTY ownership.
   - `FileStore` is the first durable store.
   - Future `SqliteStore` can support stronger querying, task history, auditing, and AI workflows.

4. Runtime layer
   - Implements PTY event loops in either the daemon process or the in-process backend.
   - Owns child process state, writer commands, output reader, resize handling, event fanout, task state, and bounded history writes.
   - Is not exposed directly to callers.

## Public API Shape

Persistent WebShell setup:

```rust
use std::sync::Arc;
use rmx::{DaemonBackend, FileStore, SessionManager};

let store = FileStore::new("/var/lib/rmx")?;
let backend = DaemonBackend::builder()
    .store(store)
    .auto_spawn(true)
    .build()
    .await?;

let manager = Arc::new(
    SessionManager::builder()
        .backend(backend)
        .build()
        .await?
);
```

Non-persistent embedded setup:

```rust
use std::sync::Arc;
use rmx::{InProcessBackend, MemoryStore, SessionManager};

let manager = Arc::new(
    SessionManager::builder()
        .backend(InProcessBackend::new(MemoryStore::new()))
        .build()
        .await?
);
```

Typical WebSocket usage:

```rust
let session = manager
    .get_or_create("dev", SessionOptions::default())
    .await?;

let history = session.history().await?;
let mut events = session.subscribe().await?;

session.resize(rows, cols).await?;
session.write_input(bytes).await?;
```

Future AI usage:

```rust
let task = session
    .run(RunOptions::new("cargo test --all"))
    .await?;

let status = task.wait().await?;
let context = session.history().await?;
```

## Core Types

```rust
pub struct SessionManager {
    // Backend wrapper.
}

#[derive(Clone)]
pub struct SessionHandle {
    // Backend-owned session reference.
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct SessionId(String);

#[derive(Clone, Debug)]
pub struct SessionOptions {
    pub shell: Option<std::path::PathBuf>,
    pub cwd: Option<std::path::PathBuf>,
    pub env: std::collections::HashMap<String, String>,
    pub rows: u16,
    pub cols: u16,
    pub history_limit_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct RunOptions {
    pub command: String,
    pub timeout: Option<std::time::Duration>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TaskId(u64);

pub struct TaskHandle {
    // Opaque task completion handle.
}

pub struct SessionEvents {
    // Opaque async event receiver.
}

#[derive(Clone, Debug)]
pub enum SessionEvent {
    Output { bytes: bytes::Bytes },
    Resized { rows: u16, cols: u16 },
    TaskStarted { task_id: TaskId, command: String },
    TaskFinished { task_id: TaskId, exit_code: Option<i32> },
    Exited { status: Option<i32> },
}

pub struct HistorySnapshot {
    pub bytes: bytes::Bytes,
    pub truncated: bool,
}
```

The exact internal fields stay private. Construction and validation happen through constructors or builders. `RunOptions` intentionally starts small: per-command cwd and env are left to future API additions because shell-specific quoting and environment semantics are easy to get wrong. First-version callers can set cwd and env when creating the session or send explicit shell commands.

## Session IDs

`SessionId::new` validates user-provided names before they enter backend or store code.

Rules:

- Empty IDs are rejected.
- IDs containing `/` are rejected.
- IDs containing NUL bytes are rejected.
- `.` and `..` are rejected.
- IDs are treated as opaque names, not paths.

This mirrors the security intent in zmx while leaving the Rust implementation free to choose its own backend storage layout.

## Error Model

`rmx` is a library, so it uses typed errors instead of `anyhow` at public boundaries.

```rust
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

Internal implementation may use contextual errors, but public methods return `Result<T, RmxError>`.

## SessionHandle API

```rust
impl SessionHandle {
    pub async fn write_input(&self, bytes: impl Into<bytes::Bytes>) -> Result<(), RmxError>;
    pub async fn resize(&self, rows: u16, cols: u16) -> Result<(), RmxError>;
    pub async fn subscribe(&self) -> Result<SessionEvents, RmxError>;
    pub async fn history(&self) -> Result<HistorySnapshot, RmxError>;

    pub async fn run(&self, options: RunOptions) -> Result<TaskHandle, RmxError>;
    pub async fn interrupt(&self) -> Result<(), RmxError>;
    pub async fn close(&self) -> Result<(), RmxError>;
}

impl TaskHandle {
    pub async fn wait(self) -> Result<TaskStatus, RmxError>;
}

pub struct TaskStatus {
    pub task_id: TaskId,
    pub exit_code: Option<i32>,
}
```

Design constraints:

- `SessionHandle` is cloneable.
- `SessionHandle` is safe to move into independent Tokio tasks.
- API methods do not block the Tokio runtime.
- Writes after session close return `RmxError::SessionClosed`.
- Common caller code should not branch on daemon vs in-process backends.

## Backend Abstraction

The backend abstraction controls live session lifecycle.

First durable profile:

- `DaemonBackend`
  - Sessions live in a local daemon process.
  - Axum can restart and reconnect.
  - The daemon owns live PTY file descriptors and shell process trees.
  - The daemon uses a local IPC transport hidden behind `SessionManager`.

Non-durable profile:

- `InProcessBackend`
  - Sessions live inside the host process.
  - Dropping the manager or shutting down the process closes sessions.
  - Best for tests, examples, and applications that do not need restart persistence.

Future profiles:

- SSH, container, namespace, or remote-agent backends can implement the same public behavior.

The public `SessionManager` API should not require users to branch on backend type for common operations.

## Daemon Packaging

`DaemonBackend` needs an independent process to keep PTY sessions alive when Axum restarts. The first version provides this as a companion helper, not as an end-user CLI.

The daemon can be started in two supported ways:

- Library-managed startup through `DaemonBackend::builder().auto_spawn(true)`.
- Supervisor-managed startup by calling a daemon entrypoint or running the packaged helper process before Axum starts.

The public WebShell integration still uses `SessionManager`; callers should not call daemon IPC methods directly for normal session operations.

## Store Abstraction

The store abstraction controls persisted session data. It does not own live PTYs.

First stores:

- `MemoryStore`
  - Stores metadata and history in memory.
  - Used by `InProcessBackend` tests and non-durable usage.

- `FileStore`
  - Stores data under a caller-provided directory.
  - Persists session metadata, bounded raw history, and task journal records.
  - Uses append-friendly files for output/history and atomic replace for compact metadata files.

Future store:

- `SqliteStore`
  - Supports stronger query patterns for AI task history, auditing, pagination, and richer metadata.

FileStore layout:

```text
<root>/
  daemon/
    socket
    pid
  sessions/
    <session-id>/
      meta.json
      history.bin
      tasks.jsonl
```

FileStore consistency rules:

- `meta.json` is written via temporary file plus atomic rename.
- `history.bin` is append-only and truncated or rotated when it exceeds the configured byte limit.
- `tasks.jsonl` is append-only so task events survive process crashes better than a single rewritten JSON file.
- Store format includes a schema version for future migration.

## Daemon Runtime Behavior

Starting or connecting:

1. `DaemonBackend::build` checks the configured daemon socket.
2. If the daemon is available, it connects.
3. If unavailable and `auto_spawn` is true, it starts a companion daemon process.
4. The daemon opens the same `FileStore` root and reconstructs the session registry from metadata.
5. Live sessions already owned by the daemon remain available after Axum restart.

Creating a daemon session:

1. Resolve shell from `SessionOptions.shell`, then `$SHELL`, then `/bin/sh`.
2. Spawn shell inside a PTY with configured cwd, env, rows, and cols.
3. Write session metadata to `FileStore`.
4. Start a runtime task that owns the PTY and receives control messages.
5. Start output handling that reads PTY bytes, publishes events, and appends to history.

Reattaching after Axum restart:

1. Axum rebuilds `SessionManager`.
2. `DaemonBackend` reconnects to the local daemon.
3. `manager.list()` returns daemon-known sessions.
4. `manager.get(id)` returns a new `SessionHandle`.
5. WebSocket handlers call `history()` for replay and `subscribe()` for live output.

If Axum restarts but the daemon survives, live sessions survive. If the daemon process also exits, only stored metadata/history/task records remain.

## In-Process Runtime Behavior

Creating an in-process session follows the same PTY event model as daemon sessions, but the runtime task lives inside the caller process. It can use `MemoryStore` or `FileStore`.

`InProcessBackend + FileStore` persists stored data but does not keep live shell sessions alive across Axum restart.

## Event Flow

Output path:

1. PTY emits bytes.
2. Runtime appends bytes to the configured store history.
3. Runtime publishes `SessionEvent::Output { bytes }`.
4. WebSocket bridges forward bytes to browser terminal clients.

Input path:

1. Browser WebSocket receives terminal input bytes.
2. Handler calls `SessionHandle::write_input`.
3. Backend sends input to the runtime that owns the PTY.
4. Runtime writes bytes to PTY stdin.

Resize path:

1. Browser terminal sends rows and cols.
2. Handler calls `SessionHandle::resize`.
3. Runtime updates PTY size.
4. Runtime publishes `SessionEvent::Resized`.

Close path:

1. Caller calls `SessionHandle::close` or manager closes the session.
2. Runtime terminates the PTY child process.
3. Runtime publishes `SessionEvent::Exited`.
4. Store metadata is updated to mark the session closed.
5. Further writes fail with `SessionClosed`.

## Command Running

`SessionHandle::run` is a shell-oriented helper for non-interactive command execution inside an existing session.

First-version behavior:

- It sends a command to the PTY as shell input.
- It appends an internal completion marker.
- It emits `TaskStarted` before sending command input.
- It appends task-started state to the store task journal.
- It emits `TaskFinished` when the completion marker is observed.
- It appends task-finished state to the store task journal.
- `TaskHandle::wait` resolves when the completion marker is observed.
- If `RunOptions.timeout` elapses before completion, `TaskHandle::wait` returns `RmxError::Timeout`.

This is appropriate for AI and automation commands. Interactive TUI programs, prompts, and editors should use `write_input` directly.

## History

History is stored as raw PTY bytes in a bounded buffer.

First-version behavior:

- `history_limit_bytes` controls maximum retained bytes per session.
- `HistorySnapshot.truncated` is true if older bytes were dropped.
- The library does not promise UTF-8, plain text, or rendered terminal state in the first version.
- `DaemonBackend + FileStore` lets Axum fetch history after restart.
- History persistence does not imply the shell process is still alive.

Future extensions can add rendered snapshots or VT parsing without changing the raw byte history API.

## Axum Integration

The intended Axum integration is:

- Store `Arc<SessionManager>` in app state.
- Validate authentication and authorization in Axum handlers before calling `rmx`.
- Use one task to forward `SessionEvent::Output` to the WebSocket.
- Use another task to forward WebSocket input and resize messages to `SessionHandle`.
- On WebSocket reconnect, call `history()` first, then `subscribe()`.

`rmx` does not own HTTP authentication, authorization, routing, or WebSocket message schemas. Those remain the application boundary.

## Security Boundaries

`rmx` accepts commands and input bytes from callers. It does not make shell execution safe by itself.

Library responsibilities:

- Validate `SessionId`.
- Keep backend paths and identifiers separated.
- Avoid logging raw terminal input/output by default.
- Avoid exposing internal PTY file descriptors in stable APIs.
- Return typed errors instead of panicking for normal runtime failures.
- Keep FileStore writes inside the configured root.

Application responsibilities:

- Authenticate users.
- Authorize access to each session.
- Decide whether a user or AI agent may run commands.
- Rate-limit session creation and command execution.
- Decide cwd, env, shell, and sandboxing policy.
- Protect the FileStore root directory.
- Avoid sending secrets into history unless the application intentionally allows it.

## Testing Strategy

Unit tests:

- `SessionId` validation accepts normal names and rejects unsafe names.
- `HistoryBuffer` retains newest bytes and reports truncation.
- `RunOptions` and `SessionOptions` defaults are stable.
- `FileStore` writes metadata atomically and keeps session IDs inside the root.
- `FileStore` appends and reloads task journal records.
- Event subscribers receive published output events.
- Closed sessions map writes to `SessionClosed`.

Tokio integration tests:

- Spawn an in-process `/bin/sh` session.
- Write `echo marker\n` and assert output contains `marker`.
- Resize the PTY and assert the operation succeeds.
- Call `history` after output and assert it contains the marker.
- Close the session and assert later writes fail.
- Run a command with `run` and assert task completion is observed.

Daemon integration tests:

- Start a daemon-backed manager with a temporary `FileStore`.
- Create a session and write output.
- Drop and rebuild the manager while leaving the daemon running.
- Reconnect to the same session, fetch history, and assert live output still works.
- Stop the daemon and assert stored metadata/history remains readable while live writes fail.

API shape tests:

- `SessionManager` can be wrapped in `Arc`.
- `SessionHandle` can be cloned and moved into Tokio tasks.
- Public types compile cleanly in an Axum-style state setup.

## Implementation Order

1. Define public types and errors.
2. Add `SessionId` validation.
3. Add bounded `HistoryBuffer`.
4. Define `SessionStore` and implement `MemoryStore`.
5. Implement `FileStore` metadata, history, and task journal persistence.
6. Define backend trait and `SessionManager` wrapper.
7. Implement `InProcessBackend` for fast local testing of the runtime.
8. Implement PTY runtime spawn, input, output, resize, close, events, and history snapshots.
9. Implement shell-oriented `run` and `TaskHandle`.
10. Implement daemon process runtime and local IPC transport.
11. Implement `DaemonBackend` connect, auto-spawn, reconnect, and live session lookup.
12. Add focused unit, Tokio integration, daemon integration, and API shape tests.
