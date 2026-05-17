use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;

use crate::history::HistorySnapshot;
use crate::store::{SessionMetadata, SessionStore, TaskRecord};
use crate::{RmxError, RmxResult, SessionId};

#[derive(Clone, Debug)]
pub struct FileStore {
    root: Arc<PathBuf>,
}

impl FileStore {
    pub fn new(root: impl AsRef<Path>) -> RmxResult<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(root.join("daemon"))?;
        std::fs::create_dir_all(root.join("sessions"))?;
        Ok(Self {
            root: Arc::new(root),
        })
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    #[must_use]
    pub fn daemon_socket_path(&self) -> PathBuf {
        self.root.join("daemon").join("socket")
    }

    fn session_dir(&self, id: &SessionId) -> PathBuf {
        self.root.join("sessions").join(id.as_str())
    }

    fn metadata_path(&self, id: &SessionId) -> PathBuf {
        self.session_dir(id).join("meta.json")
    }

    fn history_path(&self, id: &SessionId) -> PathBuf {
        self.session_dir(id).join("history.bin")
    }

    fn tasks_path(&self, id: &SessionId) -> PathBuf {
        self.session_dir(id).join("tasks.jsonl")
    }

    async fn ensure_session_dir(&self, id: &SessionId) -> RmxResult<()> {
        tokio::fs::create_dir_all(self.session_dir(id)).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl SessionStore for FileStore {
    async fn save_metadata(&self, metadata: SessionMetadata) -> RmxResult<()> {
        self.ensure_session_dir(&metadata.id).await?;
        let final_path = self.metadata_path(&metadata.id);
        let tmp_path = final_path.with_extension("json.tmp");
        let bytes =
            serde_json::to_vec_pretty(&metadata).map_err(|err| RmxError::Store(err.to_string()))?;
        tokio::fs::write(&tmp_path, bytes).await?;
        tokio::fs::rename(tmp_path, final_path).await?;
        Ok(())
    }

    async fn load_metadata(&self, id: &SessionId) -> RmxResult<Option<SessionMetadata>> {
        let path = self.metadata_path(id);
        let bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| RmxError::Store(err.to_string()))
    }

    async fn list_metadata(&self) -> RmxResult<Vec<SessionMetadata>> {
        let mut entries = tokio::fs::read_dir(self.root.join("sessions")).await?;
        let mut sessions = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            if !entry.file_type().await?.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Ok(id) = SessionId::new(name) else {
                continue;
            };
            if let Some(metadata) = self.load_metadata(&id).await? {
                sessions.push(metadata);
            }
        }
        sessions.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(sessions)
    }

    async fn append_history(&self, id: &SessionId, bytes: Bytes) -> RmxResult<()> {
        self.ensure_session_dir(id).await?;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.history_path(id))
            .await?;
        file.write_all(&bytes).await?;
        Ok(())
    }

    async fn read_history(&self, id: &SessionId) -> RmxResult<HistorySnapshot> {
        let path = self.history_path(id);
        let mut bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(err) => return Err(err.into()),
        };
        let limit = self
            .load_metadata(id)
            .await?
            .map_or(0, |metadata| metadata.options.history_limit_bytes);
        let truncated = limit > 0 && bytes.len() > limit;
        if truncated {
            bytes = bytes.split_off(bytes.len() - limit);
        }
        Ok(HistorySnapshot {
            bytes: bytes.into(),
            truncated,
        })
    }

    async fn append_task(&self, id: &SessionId, task: TaskRecord) -> RmxResult<()> {
        self.ensure_session_dir(id).await?;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.tasks_path(id))
            .await?;
        let line = serde_json::to_string(&task).map_err(|err| RmxError::Store(err.to_string()))?;
        file.write_all(line.as_bytes()).await?;
        file.write_all(b"\n").await?;
        Ok(())
    }

    async fn load_tasks(&self, id: &SessionId) -> RmxResult<Vec<TaskRecord>> {
        let path = self.tasks_path(id);
        let text = match tokio::fs::read_to_string(path).await {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(err) => return Err(err.into()),
        };
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).map_err(|err| RmxError::Store(err.to_string())))
            .collect()
    }
}
