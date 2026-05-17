mod file;
mod memory;

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::events::TaskId;
use crate::history::HistorySnapshot;
use crate::{RmxResult, SessionId, SessionOptions};

pub use file::FileStore;
pub use memory::MemoryStore;

pub const STORE_SCHEMA_VERSION: u32 = 1;

#[async_trait::async_trait]
pub trait SessionStore: Clone + Send + Sync + 'static {
    async fn save_metadata(&self, metadata: SessionMetadata) -> RmxResult<()>;
    async fn load_metadata(&self, id: &SessionId) -> RmxResult<Option<SessionMetadata>>;
    async fn list_metadata(&self) -> RmxResult<Vec<SessionMetadata>>;
    async fn append_history(&self, id: &SessionId, bytes: Bytes) -> RmxResult<()>;
    async fn read_history(&self, id: &SessionId) -> RmxResult<HistorySnapshot>;
    async fn append_task(&self, id: &SessionId, task: TaskRecord) -> RmxResult<()>;
    async fn load_tasks(&self, id: &SessionId) -> RmxResult<Vec<TaskRecord>>;
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum SessionStatus {
    Running,
    Closed,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SessionMetadata {
    pub schema_version: u32,
    pub id: SessionId,
    pub options: SessionOptions,
    pub status: SessionStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl SessionMetadata {
    #[must_use]
    pub fn new(id: SessionId, options: SessionOptions) -> Self {
        let now = now_ms();
        Self {
            schema_version: STORE_SCHEMA_VERSION,
            id,
            options,
            status: SessionStatus::Running,
            created_at_ms: now,
            updated_at_ms: now,
        }
    }

    #[must_use]
    pub fn closed(mut self) -> Self {
        self.status = SessionStatus::Closed;
        self.updated_at_ms = now_ms();
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum TaskRecordKind {
    Started,
    Finished,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct TaskRecord {
    pub schema_version: u32,
    pub task_id: TaskId,
    pub kind: TaskRecordKind,
    pub command: Option<String>,
    pub exit_code: Option<i32>,
    pub timestamp_ms: u64,
}

impl TaskRecord {
    #[must_use]
    pub fn started(task_id: u64, command: impl Into<String>) -> Self {
        Self {
            schema_version: STORE_SCHEMA_VERSION,
            task_id: TaskId::new(task_id),
            kind: TaskRecordKind::Started,
            command: Some(command.into()),
            exit_code: None,
            timestamp_ms: now_ms(),
        }
    }

    #[must_use]
    pub fn finished(task_id: u64, exit_code: Option<i32>) -> Self {
        Self {
            schema_version: STORE_SCHEMA_VERSION,
            task_id: TaskId::new(task_id),
            kind: TaskRecordKind::Finished,
            command: None,
            exit_code,
            timestamp_ms: now_ms(),
        }
    }
}

#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
