use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use crate::backend::{SessionBackend, SessionControl, SessionHandle};
use crate::daemon::protocol::{DaemonRequest, DaemonResponse, DaemonStreamMessage};
use crate::events::{SessionEvents, TaskHandle};
use crate::history::HistorySnapshot;
use crate::store::{FileStore, SessionMetadata};
use crate::{RmxError, RmxResult, RunOptions, SessionId, SessionOptions};

#[derive(Clone)]
pub struct DaemonBackend {
    client: Arc<DaemonClient>,
}

impl DaemonBackend {
    #[must_use]
    pub fn builder() -> DaemonBackendBuilder {
        DaemonBackendBuilder::default()
    }
}

#[derive(Default)]
pub struct DaemonBackendBuilder {
    store: Option<FileStore>,
    auto_spawn: bool,
    daemon_exe: Option<PathBuf>,
}

impl DaemonBackendBuilder {
    #[must_use]
    pub fn store(mut self, store: FileStore) -> Self {
        self.store = Some(store);
        self
    }

    #[must_use]
    pub fn auto_spawn(mut self, auto_spawn: bool) -> Self {
        self.auto_spawn = auto_spawn;
        self
    }

    #[must_use]
    pub fn daemon_exe(mut self, path: impl AsRef<Path>) -> Self {
        self.daemon_exe = Some(path.as_ref().to_path_buf());
        self
    }

    pub async fn build(self) -> RmxResult<DaemonBackend> {
        let store = self
            .store
            .ok_or_else(|| RmxError::Backend("daemon store is required".to_string()))?;
        let client = DaemonClient::new(store, self.daemon_exe);
        if client.connect_once().await.is_err() {
            if !self.auto_spawn {
                return Err(RmxError::DaemonUnavailable);
            }
            client.spawn_daemon()?;
            client.wait_until_ready(Duration::from_secs(5)).await?;
        }
        Ok(DaemonBackend {
            client: Arc::new(client),
        })
    }
}

#[async_trait]
impl SessionBackend for DaemonBackend {
    async fn get_or_create(
        &self,
        id: SessionId,
        options: SessionOptions,
    ) -> RmxResult<SessionHandle> {
        self.client
            .request(DaemonRequest::GetOrCreate {
                id: id.clone(),
                options,
            })
            .await?
            .into_ok()?;
        Ok(SessionHandle::new(Arc::new(DaemonSession {
            id,
            client: Arc::clone(&self.client),
        })))
    }

    async fn get(&self, id: SessionId) -> RmxResult<SessionHandle> {
        self.client
            .request(DaemonRequest::Get { id: id.clone() })
            .await?
            .into_ok()?;
        Ok(SessionHandle::new(Arc::new(DaemonSession {
            id,
            client: Arc::clone(&self.client),
        })))
    }

    async fn list(&self) -> RmxResult<Vec<SessionMetadata>> {
        match self.client.request(DaemonRequest::List).await? {
            DaemonResponse::Sessions { sessions } => Ok(sessions),
            response => response.into_error(),
        }
    }

    async fn close(&self, id: SessionId) -> RmxResult<()> {
        self.client
            .request(DaemonRequest::Close { id })
            .await?
            .into_ok()
    }
}

struct DaemonSession {
    id: SessionId,
    client: Arc<DaemonClient>,
}

#[async_trait]
impl SessionControl for DaemonSession {
    async fn write_input(&self, bytes: Bytes) -> RmxResult<()> {
        self.client
            .request(DaemonRequest::WriteInput {
                id: self.id.clone(),
                bytes: bytes.to_vec(),
            })
            .await?
            .into_ok()
    }

    async fn resize(&self, rows: u16, cols: u16) -> RmxResult<()> {
        self.client
            .request(DaemonRequest::Resize {
                id: self.id.clone(),
                rows,
                cols,
            })
            .await?
            .into_ok()
    }

    async fn subscribe(&self) -> RmxResult<SessionEvents> {
        self.client.subscribe(self.id.clone()).await
    }

    async fn history(&self) -> RmxResult<HistorySnapshot> {
        match self
            .client
            .request(DaemonRequest::History {
                id: self.id.clone(),
            })
            .await?
        {
            DaemonResponse::History { snapshot } => Ok(snapshot),
            response => response.into_error(),
        }
    }

    async fn run(&self, options: RunOptions) -> RmxResult<TaskHandle> {
        match self
            .client
            .request(DaemonRequest::Run {
                id: self.id.clone(),
                options,
            })
            .await?
        {
            DaemonResponse::TaskStatus { status } => Ok(TaskHandle::ready(status)),
            response => response.into_error(),
        }
    }

    async fn interrupt(&self) -> RmxResult<()> {
        self.client
            .request(DaemonRequest::Interrupt {
                id: self.id.clone(),
            })
            .await?
            .into_ok()
    }

    async fn close(&self) -> RmxResult<()> {
        self.client
            .request(DaemonRequest::Close {
                id: self.id.clone(),
            })
            .await?
            .into_ok()
    }
}

struct DaemonClient {
    store: FileStore,
    daemon_exe: Option<PathBuf>,
}

impl DaemonClient {
    fn new(store: FileStore, daemon_exe: Option<PathBuf>) -> Self {
        Self { store, daemon_exe }
    }

    async fn connect_once(&self) -> RmxResult<UnixStream> {
        UnixStream::connect(self.store.daemon_socket_path())
            .await
            .map_err(|_| RmxError::DaemonUnavailable)
    }

    async fn wait_until_ready(&self, timeout: Duration) -> RmxResult<()> {
        let start = std::time::Instant::now();
        while start.elapsed() < timeout {
            if self.connect_once().await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(RmxError::DaemonUnavailable)
    }

    fn spawn_daemon(&self) -> RmxResult<()> {
        let exe = self.find_daemon_exe();
        tokio::process::Command::new(exe)
            .arg("--store")
            .arg(self.store.root())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|err| RmxError::Backend(err.to_string()))?;
        Ok(())
    }

    fn find_daemon_exe(&self) -> PathBuf {
        if let Some(path) = &self.daemon_exe {
            return path.clone();
        }
        if let Some(path) = std::env::var_os("RMX_DAEMON_EXE") {
            return PathBuf::from(path);
        }
        if let Ok(current) = std::env::current_exe() {
            if let Some(dir) = current.parent() {
                let sibling = dir.join("rmx-daemon");
                if sibling.exists() {
                    return sibling;
                }
            }
        }
        PathBuf::from("rmx-daemon")
    }

    async fn request(&self, request: DaemonRequest) -> RmxResult<DaemonResponse> {
        let mut stream = self.connect_once().await?;
        let line =
            serde_json::to_string(&request).map_err(|err| RmxError::Backend(err.to_string()))?;
        stream.write_all(line.as_bytes()).await?;
        stream.write_all(b"\n").await?;

        let mut reader = BufReader::new(stream);
        let mut response = String::new();
        reader.read_line(&mut response).await?;
        serde_json::from_str(&response).map_err(|err| RmxError::Backend(err.to_string()))
    }

    async fn subscribe(&self, id: SessionId) -> RmxResult<SessionEvents> {
        let mut stream = self.connect_once().await?;
        let line = serde_json::to_string(&DaemonRequest::Subscribe { id })
            .map_err(|err| RmxError::Backend(err.to_string()))?;
        stream.write_all(line.as_bytes()).await?;
        stream.write_all(b"\n").await?;

        let mut reader = BufReader::new(stream);
        let mut first = String::new();
        reader.read_line(&mut first).await?;
        match serde_json::from_str::<DaemonStreamMessage>(&first)
            .map_err(|err| RmxError::Backend(err.to_string()))?
        {
            DaemonStreamMessage::Ready => {}
            DaemonStreamMessage::Error { message } => return Err(RmxError::Backend(message)),
            DaemonStreamMessage::Event(event) => {
                let (tx, rx) = broadcast::channel(512);
                let _ = tx.send(event);
                spawn_event_reader(reader, tx);
                return Ok(SessionEvents::new(rx));
            }
        }

        let (tx, rx) = broadcast::channel(512);
        spawn_event_reader(reader, tx);
        Ok(SessionEvents::new(rx))
    }
}

fn spawn_event_reader(
    mut reader: BufReader<UnixStream>,
    tx: broadcast::Sender<crate::SessionEvent>,
) {
    tokio::spawn(async move {
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => break,
                Ok(_) => match serde_json::from_str::<DaemonStreamMessage>(&line) {
                    Ok(DaemonStreamMessage::Event(event)) => {
                        let _ = tx.send(event);
                    }
                    Ok(DaemonStreamMessage::Ready) => {}
                    Ok(DaemonStreamMessage::Error { .. }) | Err(_) => break,
                },
            }
        }
    });
}

trait DaemonResponseExt {
    fn into_ok(self) -> RmxResult<()>;
    fn into_error<T>(self) -> RmxResult<T>;
}

impl DaemonResponseExt for DaemonResponse {
    fn into_ok(self) -> RmxResult<()> {
        match self {
            Self::Ok | Self::Session { .. } => Ok(()),
            Self::Error { message } => Err(RmxError::Backend(message)),
            _ => Err(RmxError::Backend("unexpected daemon response".to_string())),
        }
    }

    fn into_error<T>(self) -> RmxResult<T> {
        match self {
            Self::Error { message } => Err(RmxError::Backend(message)),
            _ => Err(RmxError::Backend("unexpected daemon response".to_string())),
        }
    }
}
