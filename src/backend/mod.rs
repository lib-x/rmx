mod in_process;
mod manager;
mod session;

use async_trait::async_trait;
use bytes::Bytes;

use crate::events::{SessionEvents, TaskHandle};
use crate::history::HistorySnapshot;
use crate::store::SessionMetadata;
use crate::{RmxResult, RunOptions, SessionId, SessionOptions};

pub use in_process::InProcessBackend;
pub use manager::{SessionManager, SessionManagerBuilder};
pub use session::SessionHandle;

#[async_trait]
pub trait SessionBackend: Send + Sync + 'static {
    async fn get_or_create(
        &self,
        id: SessionId,
        options: SessionOptions,
    ) -> RmxResult<SessionHandle>;
    async fn get(&self, id: SessionId) -> RmxResult<SessionHandle>;
    async fn list(&self) -> RmxResult<Vec<SessionMetadata>>;
    async fn close(&self, id: SessionId) -> RmxResult<()>;
}

#[async_trait]
pub trait SessionControl: Send + Sync + 'static {
    async fn write_input(&self, bytes: Bytes) -> RmxResult<()>;
    async fn resize(&self, rows: u16, cols: u16) -> RmxResult<()>;
    async fn subscribe(&self) -> RmxResult<SessionEvents>;
    async fn history(&self) -> RmxResult<HistorySnapshot>;
    async fn run(&self, options: RunOptions) -> RmxResult<TaskHandle>;
    async fn interrupt(&self) -> RmxResult<()>;
    async fn close(&self) -> RmxResult<()>;
}
