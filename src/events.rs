use bytes::Bytes;
use tokio::sync::{broadcast, oneshot};

use crate::{RmxError, RmxResult};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Deserialize, serde::Serialize)]
pub struct TaskId(pub(crate) u64);

impl TaskId {
    #[must_use]
    pub fn as_u64(self) -> u64 {
        self.0
    }

    pub(crate) fn new(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub enum SessionEvent {
    Output {
        bytes: Bytes,
    },
    Resized {
        rows: u16,
        cols: u16,
    },
    TaskStarted {
        task_id: TaskId,
        command: String,
    },
    TaskFinished {
        task_id: TaskId,
        exit_code: Option<i32>,
    },
    Exited {
        status: Option<i32>,
    },
}

impl SessionEvent {
    #[must_use]
    pub fn output(bytes: impl Into<Bytes>) -> Self {
        Self::Output {
            bytes: bytes.into(),
        }
    }
}

pub struct SessionEvents {
    receiver: broadcast::Receiver<SessionEvent>,
}

impl SessionEvents {
    pub(crate) fn new(receiver: broadcast::Receiver<SessionEvent>) -> Self {
        Self { receiver }
    }

    pub async fn recv(&mut self) -> RmxResult<SessionEvent> {
        self.receiver
            .recv()
            .await
            .map_err(|_| RmxError::SessionClosed)
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct TaskStatus {
    pub task_id: TaskId,
    pub exit_code: Option<i32>,
}

pub struct TaskHandle {
    receiver: oneshot::Receiver<TaskStatus>,
    timeout: Option<std::time::Duration>,
}

impl TaskHandle {
    pub(crate) fn new(
        receiver: oneshot::Receiver<TaskStatus>,
        timeout: Option<std::time::Duration>,
    ) -> Self {
        Self { receiver, timeout }
    }

    pub(crate) fn ready(status: TaskStatus) -> Self {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(status);
        Self {
            receiver: rx,
            timeout: None,
        }
    }

    pub async fn wait(self) -> RmxResult<TaskStatus> {
        if let Some(timeout) = self.timeout {
            tokio::time::timeout(timeout, self.receiver)
                .await
                .map_err(|_| RmxError::Timeout)?
                .map_err(|_| RmxError::SessionClosed)
        } else {
            self.receiver.await.map_err(|_| RmxError::SessionClosed)
        }
    }
}
