use std::collections::VecDeque;

use bytes::Bytes;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct HistorySnapshot {
    pub bytes: Bytes,
    pub truncated: bool,
}

#[derive(Debug)]
pub struct HistoryBuffer {
    bytes: VecDeque<u8>,
    limit: usize,
    truncated: bool,
}

impl HistoryBuffer {
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            bytes: VecDeque::new(),
            limit,
            truncated: false,
        }
    }

    pub fn push(&mut self, bytes: Bytes) {
        self.bytes.extend(bytes);
        while self.bytes.len() > self.limit {
            let _ = self.bytes.pop_front();
            self.truncated = true;
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> HistorySnapshot {
        HistorySnapshot {
            bytes: self.bytes.iter().copied().collect::<Vec<_>>().into(),
            truncated: self.truncated,
        }
    }
}
