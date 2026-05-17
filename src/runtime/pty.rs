use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use bytes::Bytes;
use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};

use crate::backend::SessionControl;
use crate::events::{SessionEvent, SessionEvents, TaskHandle, TaskId, TaskStatus};
use crate::history::HistorySnapshot;
use crate::runtime::{parse_marker, shell_command_with_marker};
use crate::store::{SessionMetadata, SessionStore, TaskRecord, now_ms};
use crate::{RmxError, RmxResult, RunOptions, SessionId, SessionOptions};

type TaskWaiters = Arc<Mutex<HashMap<u64, oneshot::Sender<TaskStatus>>>>;

enum RuntimeCommand {
    Write(Bytes, oneshot::Sender<RmxResult<()>>),
    Resize(u16, u16, oneshot::Sender<RmxResult<()>>),
    Close(oneshot::Sender<RmxResult<()>>),
}

pub(crate) struct PtySession<S>
where
    S: SessionStore,
{
    id: SessionId,
    store: S,
    command_tx: mpsc::Sender<RuntimeCommand>,
    events_tx: broadcast::Sender<SessionEvent>,
    next_task_id: AtomicU64,
    tasks: TaskWaiters,
    closed: AtomicBool,
}

impl<S> PtySession<S>
where
    S: SessionStore,
{
    pub(crate) async fn spawn(
        id: SessionId,
        options: SessionOptions,
        store: S,
    ) -> RmxResult<Arc<Self>> {
        let metadata = SessionMetadata::new(id.clone(), options.clone());
        store.save_metadata(metadata).await?;

        let pty_system = native_pty_system();
        let pair = pty_system
            .openpty(PtySize {
                rows: options.rows,
                cols: options.cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(pty_anyhow)?;

        let shell = resolve_shell(options.shell.clone());
        let mut command = CommandBuilder::new(shell);
        if let Some(cwd) = &options.cwd {
            command.cwd(cwd);
        }
        for (key, value) in &options.env {
            command.env(key, value);
        }

        let child = pair.slave.spawn_command(command).map_err(pty_anyhow)?;
        drop(pair.slave);

        let mut reader = pair.master.try_clone_reader().map_err(pty_anyhow)?;
        let writer = pair.master.take_writer().map_err(pty_anyhow)?;
        let master = pair.master;

        let (command_tx, command_rx) = mpsc::channel(128);
        let (output_tx, output_rx) = mpsc::unbounded_channel::<Bytes>();
        let (events_tx, _) = broadcast::channel(512);
        let tasks = Arc::new(Mutex::new(HashMap::new()));

        let session = Arc::new(Self {
            id: id.clone(),
            store: store.clone(),
            command_tx,
            events_tx: events_tx.clone(),
            next_task_id: AtomicU64::new(1),
            tasks: tasks.clone(),
            closed: AtomicBool::new(false),
        });

        std::thread::Builder::new()
            .name(format!("rmx-pty-reader-{id}"))
            .spawn(move || {
                let mut buf = [0_u8; 8192];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if output_tx.send(Bytes::copy_from_slice(&buf[..n])).is_err() {
                                break;
                            }
                        }
                    }
                }
            })
            .map_err(|err| RmxError::Backend(err.to_string()))?;

        tokio::spawn(run_output_loop(
            id.clone(),
            store.clone(),
            events_tx.clone(),
            tasks,
            output_rx,
        ));

        tokio::spawn(run_command_loop(
            id, store, events_tx, command_rx, writer, master, child,
        ));

        Ok(session)
    }

    async fn send_command(&self, command: RuntimeCommand) -> RmxResult<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(RmxError::SessionClosed);
        }
        self.command_tx
            .send(command)
            .await
            .map_err(|_| RmxError::SessionClosed)
    }
}

#[async_trait]
impl<S> SessionControl for PtySession<S>
where
    S: SessionStore,
{
    async fn write_input(&self, bytes: Bytes) -> RmxResult<()> {
        let (tx, rx) = oneshot::channel();
        self.send_command(RuntimeCommand::Write(bytes, tx)).await?;
        rx.await.map_err(|_| RmxError::SessionClosed)?
    }

    async fn resize(&self, rows: u16, cols: u16) -> RmxResult<()> {
        let (tx, rx) = oneshot::channel();
        self.send_command(RuntimeCommand::Resize(rows, cols, tx))
            .await?;
        rx.await.map_err(|_| RmxError::SessionClosed)?
    }

    async fn subscribe(&self) -> RmxResult<SessionEvents> {
        Ok(SessionEvents::new(self.events_tx.subscribe()))
    }

    async fn history(&self) -> RmxResult<HistorySnapshot> {
        self.store.read_history(&self.id).await
    }

    async fn run(&self, options: RunOptions) -> RmxResult<TaskHandle> {
        let task_id = self.next_task_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.tasks.lock().await.insert(task_id, tx);
        self.store
            .append_task(
                &self.id,
                TaskRecord::started(task_id, options.command.clone()),
            )
            .await?;
        let task_id_value = TaskId::new(task_id);
        let _ = self.events_tx.send(SessionEvent::TaskStarted {
            task_id: task_id_value,
            command: options.command.clone(),
        });
        self.write_input(Bytes::from(shell_command_with_marker(
            task_id,
            &options.command,
        )))
        .await?;
        Ok(TaskHandle::new(rx, options.timeout))
    }

    async fn interrupt(&self) -> RmxResult<()> {
        self.write_input(Bytes::from_static(b"\x03")).await
    }

    async fn close(&self) -> RmxResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(RuntimeCommand::Close(tx))
            .await
            .map_err(|_| RmxError::SessionClosed)?;
        rx.await.map_err(|_| RmxError::SessionClosed)?
    }
}

fn resolve_shell(shell: Option<PathBuf>) -> PathBuf {
    shell
        .or_else(|| std::env::var_os("SHELL").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("/bin/sh"))
}

async fn run_output_loop<S>(
    id: SessionId,
    store: S,
    events_tx: broadcast::Sender<SessionEvent>,
    tasks: TaskWaiters,
    mut output_rx: mpsc::UnboundedReceiver<Bytes>,
) where
    S: SessionStore,
{
    let mut recent = String::new();
    while let Some(bytes) = output_rx.recv().await {
        let _ = store.append_history(&id, bytes.clone()).await;
        let _ = events_tx.send(SessionEvent::Output {
            bytes: bytes.clone(),
        });

        recent.push_str(&String::from_utf8_lossy(&bytes));
        if recent.len() > 8192 {
            let keep_from = recent.len().saturating_sub(4096);
            recent = recent.split_off(keep_from);
        }

        if let Some((task_id, exit_code)) = parse_marker(&recent) {
            if let Some(tx) = tasks.lock().await.remove(&task_id) {
                let status = TaskStatus {
                    task_id: TaskId::new(task_id),
                    exit_code,
                };
                let _ = store
                    .append_task(&id, TaskRecord::finished(task_id, exit_code))
                    .await;
                let _ = events_tx.send(SessionEvent::TaskFinished {
                    task_id: status.task_id,
                    exit_code,
                });
                let _ = tx.send(status);
            }
        }
    }
    let _ = events_tx.send(SessionEvent::Exited { status: None });
}

async fn run_command_loop<S>(
    id: SessionId,
    store: S,
    events_tx: broadcast::Sender<SessionEvent>,
    mut command_rx: mpsc::Receiver<RuntimeCommand>,
    writer: Box<dyn Write + Send>,
    master: Box<dyn portable_pty::MasterPty + Send>,
    child: Box<dyn portable_pty::Child + Send + Sync>,
) where
    S: SessionStore,
{
    let writer = Arc::new(StdMutex::new(writer));
    let master = Arc::new(StdMutex::new(master));
    let child = Arc::new(StdMutex::new(child));

    while let Some(command) = command_rx.recv().await {
        match command {
            RuntimeCommand::Write(bytes, ack) => {
                let writer = Arc::clone(&writer);
                let result = tokio::task::spawn_blocking(move || {
                    writer
                        .lock()
                        .map_err(|_| RmxError::SessionClosed)?
                        .write_all(&bytes)
                        .map_err(RmxError::Pty)
                })
                .await
                .map_err(|err| RmxError::Backend(err.to_string()))
                .and_then(std::convert::identity);
                let _ = ack.send(result);
            }
            RuntimeCommand::Resize(rows, cols, ack) => {
                let master = Arc::clone(&master);
                let result = tokio::task::spawn_blocking(move || {
                    master
                        .lock()
                        .map_err(|_| RmxError::SessionClosed)?
                        .resize(PtySize {
                            rows,
                            cols,
                            pixel_width: 0,
                            pixel_height: 0,
                        })
                        .map_err(pty_anyhow)
                })
                .await
                .map_err(|err| RmxError::Backend(err.to_string()))
                .and_then(std::convert::identity);
                if result.is_ok() {
                    let _ = events_tx.send(SessionEvent::Resized { rows, cols });
                }
                let _ = ack.send(result);
            }
            RuntimeCommand::Close(ack) => {
                let child = Arc::clone(&child);
                let result = tokio::task::spawn_blocking(move || {
                    child
                        .lock()
                        .map_err(|_| RmxError::SessionClosed)?
                        .kill()
                        .map_err(RmxError::Pty)
                })
                .await
                .map_err(|err| RmxError::Backend(err.to_string()))
                .and_then(std::convert::identity);
                if result.is_ok() {
                    if let Ok(Some(metadata)) = store.load_metadata(&id).await {
                        let mut metadata = metadata.closed();
                        metadata.updated_at_ms = now_ms();
                        let _ = store.save_metadata(metadata).await;
                    }
                    let _ = events_tx.send(SessionEvent::Exited { status: None });
                }
                let _ = ack.send(result);
                break;
            }
        }
    }
}

fn pty_anyhow(err: anyhow::Error) -> RmxError {
    RmxError::Pty(std::io::Error::other(err))
}
