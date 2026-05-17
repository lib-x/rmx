use std::sync::Arc;

use bytes::Bytes;

use crate::backend::SessionControl;
use crate::events::{SessionEvents, TaskHandle};
use crate::history::HistorySnapshot;
use crate::{RmxResult, RunOptions};

#[derive(Clone)]
pub struct SessionHandle {
    inner: Arc<dyn SessionControl>,
}

impl SessionHandle {
    pub(crate) fn new(inner: Arc<dyn SessionControl>) -> Self {
        Self { inner }
    }

    pub async fn write_input(&self, bytes: impl AsRef<[u8]> + Send) -> RmxResult<()> {
        self.inner
            .write_input(Bytes::copy_from_slice(bytes.as_ref()))
            .await
    }

    pub async fn resize(&self, rows: u16, cols: u16) -> RmxResult<()> {
        self.inner.resize(rows, cols).await
    }

    pub async fn subscribe(&self) -> RmxResult<SessionEvents> {
        self.inner.subscribe().await
    }

    pub async fn history(&self) -> RmxResult<HistorySnapshot> {
        self.inner.history().await
    }

    pub async fn run(&self, options: RunOptions) -> RmxResult<TaskHandle> {
        self.inner.run(options).await
    }

    pub async fn interrupt(&self) -> RmxResult<()> {
        self.inner.interrupt().await
    }

    pub async fn close(&self) -> RmxResult<()> {
        self.inner.close().await
    }
}
