# rmx WebShell Library Design

## Goal

`rmx` is a Tokio-first Rust library for managing interactive PTY-backed shell sessions from an Axum WebShell backend. It exposes a stable API for WebSocket terminal clients and future AI agents without binding callers to a specific session lifecycle implementation.

The first implementation provides in-process sessions that live inside the Axum server process. The public API is designed around a backend abstraction so later implementations can add daemon-backed, SSH-backed, container-backed, or remote-agent-backed sessions without changing normal caller code.

## Non-Goals

- `rmx` will not implement a CLI in the first version.
- `rmx` will not preserve zmx's Unix socket wire protocol.
- `rmx` will not expose raw PTY file descriptors as part of the stable public API.
- `rmx` will not implement full terminal rendering, HTML history, or plain-text VT parsing in the first version.

## Primary Consumers

- Axum WebShell handlers that store `Arc<SessionManager>` in application state.
- WebSocket tasks that bridge browser terminal input/output to a session.
- Future AI integrations that need to run commands, observe output, inspect history, interrupt tasks, and wait for completion.

## Architecture

The library has three layers:

1. Public API layer
   - Owns stable caller-facing types such as `SessionManager`, `SessionHandle`, `SessionId`, `SessionOptions`, `RunOptions`, `TaskHandle`, `SessionEvent`, and `HistorySnapshot`.
   - Keeps API objects `Send + Sync` friendly for Axum state and Tokio tasks.

2. Backend layer
   - Defines a `SessionBackend` trait used internally by `SessionManager`.
   - First version ships `InProcessBackend`.
   - Future backends can preserve the same API while changing where sessions live.

3. Runtime layer
   - Implements the in-process PTY event loop.
   - Owns PTY child process state, writer commands, output reader, resize handling, event broadcast, task state, and bounded history.
   - Is not exposed directly to callers.

## Public API Shape

Typical setup:

```rust
use std::sync::Arc;
use rmx::{InProcessBackend, SessionManager};

let manager = Arc::new(
    SessionManager::builder()
        .backend(InProcessBackend::new())
        .build()
        .await?
);
```

Typical WebSocket usage:

```rust
let session = manager
    .get_or_create("dev", SessionOptions::default())
    .await?;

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

`SessionId::new` validates user-provided names before they enter backend code.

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

    #[error("operation timed out")]
    Timeout,

    #[error("session is closed")]
    SessionClosed,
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

## Backend Abstraction

The backend abstraction controls session lifecycle and storage location.

First version:

- `InProcessBackend`
  - Sessions live inside the host process.
  - Dropping the manager or shutting down the process closes sessions.
  - Best for first WebShell integration.

Future versions:

- `DaemonBackend`
  - Sessions live outside the Axum process.
  - Axum can reconnect after restart.
  - Requires a separate protocol and lifecycle manager.

- Custom backends
  - SSH, container, namespace, remote agent, or sandboxed environment backends can implement the same behavior.

The public `SessionManager` API should not require users to branch on backend type for common operations.

## In-Process Runtime Behavior

Creating an in-process session:

1. Resolve shell from `SessionOptions.shell`, then `$SHELL`, then `/bin/sh`.
2. Spawn shell inside a PTY with configured cwd, env, rows, and cols.
3. Start a runtime task that owns the PTY and receives control messages.
4. Start output handling that reads PTY bytes and publishes events.
5. Keep a bounded byte history for reconnects and AI context.

Output path:

1. PTY emits bytes.
2. Runtime appends bytes to `HistoryBuffer`.
3. Runtime publishes `SessionEvent::Output { bytes }`.
4. WebSocket bridges forward bytes to browser terminal clients.

Input path:

1. Browser WebSocket receives terminal input bytes.
2. Handler calls `SessionHandle::write_input`.
3. Runtime writes bytes to PTY stdin.

Resize path:

1. Browser terminal sends rows and cols.
2. Handler calls `SessionHandle::resize`.
3. Runtime updates PTY size.
4. Runtime publishes `SessionEvent::Resized`.

Close path:

1. Caller calls `SessionHandle::close` or manager closes the session.
2. Runtime terminates the PTY child process.
3. Runtime publishes `SessionEvent::Exited`.
4. Further writes fail with `SessionClosed`.

## Command Running

`SessionHandle::run` is a shell-oriented helper for non-interactive command execution inside an existing session.

First-version behavior:

- It sends a command to the PTY as shell input.
- It appends an internal completion marker.
- It emits `TaskStarted` before sending command input.
- It emits `TaskFinished` when the completion marker is observed.
- `TaskHandle::wait` resolves when the completion marker is observed.
- If `RunOptions.timeout` elapses before completion, `TaskHandle::wait` returns `RmxError::Timeout`.

This is appropriate for AI and automation commands. Interactive TUI programs, prompts, and editors should use `write_input` directly.

## History

History is stored as raw PTY bytes in a bounded ring buffer.

First-version behavior:

- `history_limit_bytes` controls maximum retained bytes per session.
- `HistorySnapshot.truncated` is true if older bytes were dropped.
- The library does not promise UTF-8, plain text, or rendered terminal state in the first version.

Future extensions can add rendered snapshots or VT parsing without changing the raw byte history API.

## Axum Integration

The intended Axum integration is:

- Store `Arc<SessionManager>` in app state.
- Validate authentication and authorization in Axum handlers before calling `rmx`.
- Use one task to forward `SessionEvent::Output` to the WebSocket.
- Use another task to forward WebSocket input and resize messages to `SessionHandle`.

`rmx` does not own HTTP authentication, authorization, routing, or WebSocket message schemas. Those remain the application boundary.

## Security Boundaries

`rmx` accepts commands and input bytes from callers. It does not make shell execution safe by itself.

Library responsibilities:

- Validate `SessionId`.
- Keep backend paths and identifiers separated.
- Avoid logging raw terminal input/output by default.
- Avoid exposing internal PTY file descriptors in stable APIs.
- Return typed errors instead of panicking for normal runtime failures.

Application responsibilities:

- Authenticate users.
- Authorize access to each session.
- Decide whether a user or AI agent may run commands.
- Rate-limit session creation and command execution.
- Decide cwd, env, shell, and sandboxing policy.
- Avoid sending secrets into history unless the application intentionally allows it.

## Testing Strategy

Unit tests:

- `SessionId` validation accepts normal names and rejects unsafe names.
- `HistoryBuffer` retains newest bytes and reports truncation.
- `RunOptions` and `SessionOptions` defaults are stable.
- Event subscribers receive published output events.
- Closed sessions map writes to `SessionClosed`.

Tokio integration tests:

- Spawn a `/bin/sh` session.
- Write `echo marker\n` and assert output contains `marker`.
- Resize the PTY and assert the operation succeeds.
- Call `history` after output and assert it contains the marker.
- Close the session and assert later writes fail.
- Run a command with `run` and assert task completion is observed.

API shape tests:

- `SessionManager` can be wrapped in `Arc`.
- `SessionHandle` can be cloned and moved into Tokio tasks.
- Public types compile cleanly in an Axum-style state setup.

## Implementation Order

1. Define public types and errors.
2. Add `SessionId` validation.
3. Add bounded `HistoryBuffer`.
4. Define backend trait and `SessionManager` wrapper.
5. Implement `InProcessBackend` session registry.
6. Implement PTY runtime spawn, input, output, resize, and close.
7. Implement event subscription and history snapshots.
8. Implement shell-oriented `run` and `TaskHandle`.
9. Add focused unit and integration tests.
