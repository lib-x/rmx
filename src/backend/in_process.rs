use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::RwLock;

use crate::backend::{SessionBackend, SessionHandle};
use crate::runtime::PtySession;
use crate::store::{SessionMetadata, SessionStore};
use crate::{RmxError, RmxResult, SessionId, SessionOptions};

#[derive(Clone)]
pub struct InProcessBackend<S> {
    store: S,
    sessions: Arc<RwLock<HashMap<SessionId, SessionHandle>>>,
}

impl<S> InProcessBackend<S>
where
    S: SessionStore,
{
    #[must_use]
    pub fn new(store: S) -> Self {
        Self {
            store,
            sessions: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl<S> SessionBackend for InProcessBackend<S>
where
    S: SessionStore,
{
    async fn get_or_create(
        &self,
        id: SessionId,
        options: SessionOptions,
    ) -> RmxResult<SessionHandle> {
        if let Some(session) = self.sessions.read().await.get(&id).cloned() {
            return Ok(session);
        }

        let session = PtySession::spawn(id.clone(), options, self.store.clone()).await?;
        let handle = SessionHandle::new(session);
        self.sessions.write().await.insert(id, handle.clone());
        Ok(handle)
    }

    async fn get(&self, id: SessionId) -> RmxResult<SessionHandle> {
        self.sessions
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or(RmxError::SessionNotFound(id))
    }

    async fn list(&self) -> RmxResult<Vec<SessionMetadata>> {
        self.store.list_metadata().await
    }

    async fn close(&self, id: SessionId) -> RmxResult<()> {
        let session = self
            .sessions
            .write()
            .await
            .remove(&id)
            .ok_or_else(|| RmxError::SessionNotFound(id.clone()))?;
        session.close().await
    }
}
