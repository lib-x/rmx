#![allow(clippy::missing_errors_doc)]

pub mod backend;
pub mod daemon;
pub mod error;
pub mod events;
pub mod history;
pub mod id;
pub mod options;
pub mod runtime;
pub mod store;

pub use backend::{InProcessBackend, SessionHandle, SessionManager};
pub use daemon::DaemonBackend;
pub use error::{RmxError, RmxResult};
pub use events::{SessionEvent, SessionEvents, TaskHandle, TaskId, TaskStatus};
pub use id::SessionId;
pub use options::{RunOptions, SessionOptions};
pub use store::{FileStore, MemoryStore};
