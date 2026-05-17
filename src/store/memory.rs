use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::RwLock;

use crate::history::{HistoryBuffer, HistorySnapshot};
use crate::store::{SessionMetadata, SessionStore, TaskRecord};
use crate::{RmxResult, SessionId};

#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    inner: Arc<RwLock<HashMap<SessionId, StoredSession>>>,
}

#[derive(Debug)]
struct StoredSession {
    metadata: SessionMetadata,
    history: HistoryBuffer,
    tasks: Vec<TaskRecord>,
}

impl MemoryStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl SessionStore for MemoryStore {
    async fn save_metadata(&self, metadata: SessionMetadata) -> RmxResult<()> {
        let mut inner = self.inner.write().await;
        inner
            .entry(metadata.id.clone())
            .and_modify(|stored| stored.metadata = metadata.clone())
            .or_insert_with(|| StoredSession {
                history: HistoryBuffer::new(metadata.options.history_limit_bytes),
                metadata,
                tasks: Vec::new(),
            });
        Ok(())
    }

    async fn load_metadata(&self, id: &SessionId) -> RmxResult<Option<SessionMetadata>> {
        Ok(self
            .inner
            .read()
            .await
            .get(id)
            .map(|stored| stored.metadata.clone()))
    }

    async fn list_metadata(&self) -> RmxResult<Vec<SessionMetadata>> {
        let mut sessions = self
            .inner
            .read()
            .await
            .values()
            .map(|stored| stored.metadata.clone())
            .collect::<Vec<_>>();
        sessions.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(sessions)
    }

    async fn append_history(&self, id: &SessionId, bytes: Bytes) -> RmxResult<()> {
        if let Some(stored) = self.inner.write().await.get_mut(id) {
            stored.history.push(bytes);
        }
        Ok(())
    }

    async fn read_history(&self, id: &SessionId) -> RmxResult<HistorySnapshot> {
        Ok(self.inner.read().await.get(id).map_or_else(
            || HistoryBuffer::new(0).snapshot(),
            |stored| stored.history.snapshot(),
        ))
    }

    async fn append_task(&self, id: &SessionId, task: TaskRecord) -> RmxResult<()> {
        if let Some(stored) = self.inner.write().await.get_mut(id) {
            stored.tasks.push(task);
        }
        Ok(())
    }

    async fn load_tasks(&self, id: &SessionId) -> RmxResult<Vec<TaskRecord>> {
        Ok(self
            .inner
            .read()
            .await
            .get(id)
            .map_or_else(Vec::new, |stored| stored.tasks.clone()))
    }
}
