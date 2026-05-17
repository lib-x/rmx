use crate::SessionId;

pub type RmxResult<T> = Result<T, RmxError>;

#[derive(thiserror::Error, Debug)]
pub enum RmxError {
    #[error("session not found: {0}")]
    SessionNotFound(SessionId),

    #[error("session already exists: {0}")]
    SessionAlreadyExists(SessionId),

    #[error("invalid session id: {0}")]
    InvalidSessionId(String),

    #[error("pty error: {0}")]
    Pty(#[from] std::io::Error),

    #[error("backend error: {0}")]
    Backend(String),

    #[error("store error: {0}")]
    Store(String),

    #[error("operation timed out")]
    Timeout,

    #[error("session is closed")]
    SessionClosed,

    #[error("daemon is unavailable")]
    DaemonUnavailable,
}
