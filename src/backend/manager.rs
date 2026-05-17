use std::sync::Arc;

use crate::backend::{SessionBackend, SessionHandle};
use crate::store::SessionMetadata;
use crate::{RmxError, RmxResult, SessionId, SessionOptions};

pub struct SessionManager {
    backend: Arc<dyn SessionBackend>,
}

impl SessionManager {
    #[must_use]
    pub fn builder() -> SessionManagerBuilder {
        SessionManagerBuilder { backend: None }
    }

    pub async fn get_or_create(
        &self,
        id: impl AsRef<str> + Send,
        options: SessionOptions,
    ) -> RmxResult<SessionHandle> {
        self.backend
            .get_or_create(SessionId::new(id.as_ref())?, options)
            .await
    }

    pub async fn get(&self, id: impl AsRef<str> + Send) -> RmxResult<SessionHandle> {
        self.backend.get(SessionId::new(id.as_ref())?).await
    }

    pub async fn list(&self) -> RmxResult<Vec<SessionMetadata>> {
        self.backend.list().await
    }

    pub async fn close(&self, id: impl AsRef<str> + Send) -> RmxResult<()> {
        self.backend.close(SessionId::new(id.as_ref())?).await
    }
}

pub struct SessionManagerBuilder {
    backend: Option<Arc<dyn SessionBackend>>,
}

impl SessionManagerBuilder {
    #[must_use]
    pub fn backend<B>(mut self, backend: B) -> Self
    where
        B: SessionBackend,
    {
        self.backend = Some(Arc::new(backend));
        self
    }

    #[allow(clippy::unused_async)]
    pub async fn build(self) -> RmxResult<SessionManager> {
        let backend = self
            .backend
            .ok_or_else(|| RmxError::Backend("session backend is required".to_string()))?;
        Ok(SessionManager { backend })
    }
}
