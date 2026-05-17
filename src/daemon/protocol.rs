use crate::events::{SessionEvent, TaskId, TaskStatus};
use crate::history::HistorySnapshot;
use crate::store::SessionMetadata;
use crate::{RunOptions, SessionId, SessionOptions};

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub enum DaemonRequest {
    GetOrCreate {
        id: SessionId,
        options: SessionOptions,
    },
    Get {
        id: SessionId,
    },
    List,
    WriteInput {
        id: SessionId,
        bytes: Vec<u8>,
    },
    Resize {
        id: SessionId,
        rows: u16,
        cols: u16,
    },
    History {
        id: SessionId,
    },
    Run {
        id: SessionId,
        options: RunOptions,
    },
    WaitTask {
        id: SessionId,
        task_id: TaskId,
    },
    Interrupt {
        id: SessionId,
    },
    Close {
        id: SessionId,
    },
    Subscribe {
        id: SessionId,
    },
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub enum DaemonResponse {
    Ok,
    Session { metadata: SessionMetadata },
    Sessions { sessions: Vec<SessionMetadata> },
    History { snapshot: HistorySnapshot },
    Task { task_id: TaskId },
    TaskStatus { status: TaskStatus },
    Error { message: String },
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub enum DaemonStreamMessage {
    Ready,
    Event(SessionEvent),
    Error { message: String },
}
